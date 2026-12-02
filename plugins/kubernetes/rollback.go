package kubernetes

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"strconv"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	rolloutOwnerAnnotation = "reliability.kubeoperator.io/rollout-owner"
	rolloutRevision        = "deployment.kubernetes.io/revision"
	rollbackAPITimeout     = 8 * time.Second
)

type RollbackTarget struct {
	client clientset.Interface
	reader client.Reader
}

// NewRollbackTarget requires a direct API reader for all preflight and verification reads.
func NewRollbackTarget(kube clientset.Interface, reader client.Reader) *RollbackTarget {
	return &RollbackTarget{client: kube, reader: reader}
}

func (r *RollbackTarget) Inspect(ctx context.Context, namespace, name string, intent api.RollbackIntent) (action.Target, error) {
	ctx, cancel := context.WithTimeout(ctx, rollbackAPITimeout)
	defer cancel()
	target, _, err := r.prepare(ctx, namespace, name, intent, nil)
	return target, err
}

func (r *RollbackTarget) Update(ctx context.Context, namespace, name string, target action.Target, intent api.RollbackIntent, dryRun bool, beforeWrite func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, rollbackAPITimeout)
	defer cancel()
	_, template, err := r.prepare(ctx, namespace, name, intent, &target)
	if err != nil {
		return err
	}

	patch, err := json.Marshal([]rollbackPatchOperation{
		{Operation: "test", Path: "/metadata/uid", Value: target.UID},
		{Operation: "test", Path: "/metadata/resourceVersion", Value: target.ResourceVersion},
		{Operation: "replace", Path: "/spec/template", Value: template},
	})
	if err != nil {
		return fmt.Errorf("encode Deployment rollback patch: %w", err)
	}
	var options metav1.PatchOptions
	if dryRun {
		options.DryRun = []string{metav1.DryRunAll}
	}
	var result appsv1.Deployment
	if beforeWrite != nil {
		if err := beforeWrite(ctx); err != nil {
			return err
		}
	}
	// Only the action service may resolve an ambiguous result after submission.
	err = r.client.AppsV1().RESTClient().Patch(types.JSONPatchType).Namespace(namespace).Resource("deployments").Name(name).
		VersionedParams(&options, scheme.ParameterCodec).Body(patch).MaxRetries(0).Do(ctx).Into(&result)
	if err != nil {
		return fmt.Errorf("patch Deployment rollback %s/%s: %w", namespace, name, err)
	}
	digest, err := RollbackTemplateDigest(result.Spec.Template)
	if err != nil {
		return fmt.Errorf("digest Deployment rollback response %s/%s: %w", namespace, name, err)
	}
	if result.UID != target.UID || result.ResourceVersion == "" || result.Spec.Replicas == nil ||
		*result.Spec.Replicas != target.Replicas || digest != intent.TemplateDigest {
		return fmt.Errorf("Deployment rollback %s/%s response did not confirm the approved state", namespace, name)
	}
	return nil
}

type rollbackPatchOperation struct {
	Operation string `json:"op"`
	Path      string `json:"path"`
	Value     any    `json:"value"`
}

func (r *RollbackTarget) Verify(ctx context.Context, namespace, name string, uid types.UID, intent api.RollbackIntent) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, rollbackAPITimeout)
	defer cancel()
	deployment, err := r.deployment(ctx, namespace, name)
	if err != nil {
		return false, err
	}
	if uid == "" || deployment.UID != uid || !deployment.DeletionTimestamp.IsZero() ||
		deployment.Spec.Replicas == nil || *deployment.Spec.Replicas <= 0 {
		return false, nil
	}
	digest, err := RollbackTemplateDigest(deployment.Spec.Template)
	if err != nil {
		return false, fmt.Errorf("digest Deployment template %s/%s: %w", namespace, name, err)
	}
	replicas, status := *deployment.Spec.Replicas, deployment.Status
	return digest == intent.TemplateDigest && status.ObservedGeneration >= deployment.Generation &&
		status.Replicas == replicas && status.UpdatedReplicas == replicas && status.ReadyReplicas == replicas &&
		status.AvailableReplicas == replicas, nil
}

func (r *RollbackTarget) prepare(ctx context.Context, namespace, name string, intent api.RollbackIntent, expected *action.Target) (action.Target, json.RawMessage, error) {
	deployment, err := r.deployment(ctx, namespace, name)
	if apierrors.IsNotFound(err) {
		return action.Target{}, nil, fmt.Errorf("%w: %w", action.ErrRollbackDenied, err)
	}
	if err != nil {
		return action.Target{}, nil, err
	}
	if err := checkRollbackDeployment(deployment, intent.Revision); err != nil {
		return action.Target{}, nil, err
	}
	target := action.Target{UID: deployment.UID, ResourceVersion: deployment.ResourceVersion, Replicas: *deployment.Spec.Replicas}
	if expected != nil && (target.UID != expected.UID || target.ResourceVersion != expected.ResourceVersion || target.Replicas != expected.Replicas) {
		return action.Target{}, nil, rollbackDenied("Deployment identity, resource version, or replicas changed before submission")
	}
	template, err := r.historyTemplate(ctx, deployment, intent)
	if err != nil {
		return action.Target{}, nil, err
	}
	current, err := RollbackTemplateDigest(deployment.Spec.Template)
	if err != nil {
		return action.Target{}, nil, fmt.Errorf("digest current Deployment template %s/%s: %w", namespace, name, err)
	}
	if current == intent.TemplateDigest {
		return action.Target{}, nil, rollbackDenied("Deployment template already matches the approved revision")
	}
	target.TemplateDigest = current
	return target, template, nil
}

func (r *RollbackTarget) deployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	var deployment appsv1.Deployment
	if err := r.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &deployment); err != nil {
		return nil, fmt.Errorf("get Deployment %s/%s: %w", namespace, name, err)
	}
	return &deployment, nil
}

func checkRollbackDeployment(deployment *appsv1.Deployment, revision int64) error {
	if deployment.UID == "" || deployment.ResourceVersion == "" || !deployment.DeletionTimestamp.IsZero() {
		return rollbackDenied("Deployment is deleting or has no identity or resource version")
	}
	if deployment.Annotations[rolloutOwnerAnnotation] != "manual" || deployment.Spec.Paused {
		return rollbackDenied("Deployment must have manual rollout ownership and be unpaused")
	}
	if deployment.Spec.Replicas == nil || *deployment.Spec.Replicas <= 0 || deployment.Status.AvailableReplicas < 1 ||
		deployment.Status.ObservedGeneration < deployment.Generation {
		return rollbackDenied("Deployment must have a current controller observation and at least one available replica")
	}
	strategy := deployment.Spec.Strategy
	if strategy.Type != appsv1.RollingUpdateDeploymentStrategyType || strategy.RollingUpdate == nil {
		return rollbackDenied("Deployment must use RollingUpdate")
	}
	replicas := int(*deployment.Spec.Replicas)
	unavailable, unavailableErr := intstr.GetScaledValueFromIntOrPercent(strategy.RollingUpdate.MaxUnavailable, replicas, false)
	surge, surgeErr := intstr.GetScaledValueFromIntOrPercent(strategy.RollingUpdate.MaxSurge, replicas, true)
	if unavailableErr != nil || surgeErr != nil || unavailable != 0 || surge <= 0 {
		return rollbackDenied("Deployment must have effective maxUnavailable=0 and maxSurge greater than zero")
	}
	current, err := strconv.ParseInt(deployment.Annotations[rolloutRevision], 10, 64)
	if err != nil || revision <= 0 || revision >= current {
		return rollbackDenied("requested rollback revision must be older than the current Deployment revision")
	}
	return nil
}

func (r *RollbackTarget) historyTemplate(ctx context.Context, deployment *appsv1.Deployment, intent api.RollbackIntent) (json.RawMessage, error) {
	if intent.ReplicaSetName == "" || intent.ReplicaSetUID == "" {
		return nil, rollbackDenied("approved ReplicaSet name and UID are required")
	}
	var source appsv1.ReplicaSet
	key := client.ObjectKey{Namespace: deployment.Namespace, Name: intent.ReplicaSetName}
	if err := r.reader.Get(ctx, key, &source); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, rollbackDenied("approved ReplicaSet does not exist")
		}
		return nil, fmt.Errorf("get rollback ReplicaSet %s: %w", key, err)
	}
	owner := metav1.GetControllerOfNoCopy(&source)
	if source.UID != intent.ReplicaSetUID || !source.DeletionTimestamp.IsZero() || owner == nil || owner.UID != deployment.UID ||
		owner.Name != deployment.Name || owner.Kind != "Deployment" || owner.APIVersion != appsv1.SchemeGroupVersion.String() {
		return nil, rollbackDenied("approved ReplicaSet must be live and controlled by the target Deployment UID")
	}
	revision, err := strconv.ParseInt(source.Annotations[rolloutRevision], 10, 64)
	if err != nil || revision != intent.Revision {
		return nil, rollbackDenied("ReplicaSet revision does not match the approved revision")
	}
	template, digest, err := encodeRollbackTemplate(source.Spec.Template)
	if err != nil {
		return nil, fmt.Errorf("encode rollback ReplicaSet template %s: %w", key, err)
	}
	if digest != intent.TemplateDigest {
		return nil, rollbackDenied("ReplicaSet template does not match the approved digest")
	}
	return template, nil
}

func rollbackDenied(reason string) error {
	return fmt.Errorf("%w: %s", action.ErrRollbackDenied, reason)
}

// RollbackTemplateDigest returns the SHA-256 of the template JSON without the Deployment controller's hash label.
func RollbackTemplateDigest(template corev1.PodTemplateSpec) (string, error) {
	_, digest, err := encodeRollbackTemplate(template)
	return digest, err
}

func encodeRollbackTemplate(template corev1.PodTemplateSpec) (json.RawMessage, string, error) {
	if _, found := template.Labels[appsv1.DefaultDeploymentUniqueLabelKey]; found {
		template.Labels = maps.Clone(template.Labels)
		delete(template.Labels, appsv1.DefaultDeploymentUniqueLabelKey)
	}
	data, err := json.Marshal(template)
	if err != nil {
		return nil, "", err
	}
	digest := sha256.Sum256(data)
	return data, hex.EncodeToString(digest[:]), nil
}
