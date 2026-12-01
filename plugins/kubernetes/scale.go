package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/action"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	scaleOwnerAnnotation = "reliability.kubeoperator.io/scale-owner"
	scaleInspectionPages = 8
	scaleAPITimeout      = 8 * time.Second
)

type ScaleTarget struct {
	client clientset.Interface
	reader client.Reader
}

func NewScaleTarget(kube clientset.Interface, reader client.Reader) *ScaleTarget {
	return &ScaleTarget{client: kube, reader: reader}
}

func (s *ScaleTarget) Inspect(ctx context.Context, namespace, name string) (action.Target, error) {
	ctx, cancel := context.WithTimeout(ctx, scaleAPITimeout)
	defer cancel()

	deployment, err := s.getDeployment(ctx, namespace, name)
	if err != nil {
		return action.Target{}, err
	}
	if !deployment.DeletionTimestamp.IsZero() {
		return action.Target{}, apierrors.NewNotFound(appsv1.Resource("deployments"), name)
	}
	target, err := s.Observe(ctx, namespace, name)
	if err != nil {
		return action.Target{}, err
	}
	if target.UID != deployment.UID || target.ResourceVersion != deployment.ResourceVersion {
		return action.Target{}, errors.New("deployment changed during scale inspection")
	}
	target.ScaleOwner = deployment.Annotations[scaleOwnerAnnotation]
	complete, _, err := scanPages(ctx, s.reader, namespace, scaleInspectionPages,
		func(list *autoscalingv2.HorizontalPodAutoscalerList) []autoscalingv2.HorizontalPodAutoscaler {
			return list.Items
		},
		func(hpa autoscalingv2.HorizontalPodAutoscaler) {
			ref := hpa.Spec.ScaleTargetRef
			if ref.Name == name && targetsDeployment(ref) {
				target.Autoscaled = true
			}
		})
	if err != nil {
		return action.Target{}, fmt.Errorf("inspect HorizontalPodAutoscalers in %s: %w", namespace, err)
	}
	if !complete {
		return action.Target{}, fmt.Errorf("HorizontalPodAutoscaler inspection limit exceeded in %s", namespace)
	}
	return target, nil
}

func targetsDeployment(ref autoscalingv2.CrossVersionObjectReference) bool {
	if !strings.EqualFold(ref.Kind, "Deployment") {
		return false
	}
	version, err := schema.ParseGroupVersion(ref.APIVersion)
	return err != nil || version.Group == "" || version.Group == "apps" || version.Group == "extensions"
}

func (s *ScaleTarget) Observe(ctx context.Context, namespace, name string) (action.Target, error) {
	ctx, cancel := context.WithTimeout(ctx, scaleAPITimeout)
	defer cancel()

	scale, err := s.client.AppsV1().Deployments(namespace).GetScale(ctx, name, metav1.GetOptions{})
	if err != nil {
		return action.Target{}, fmt.Errorf("get Deployment scale %s/%s: %w", namespace, name, err)
	}
	if scale.UID == "" || scale.ResourceVersion == "" {
		return action.Target{}, fmt.Errorf("Deployment scale %s/%s omitted identity or resource version", namespace, name)
	}
	return action.Target{UID: scale.UID, ResourceVersion: scale.ResourceVersion, Replicas: scale.Spec.Replicas}, nil
}

func (s *ScaleTarget) Update(ctx context.Context, namespace, name string, target action.Target, replicas int32, dryRun bool) error {
	if target.UID == "" || target.ResourceVersion == "" {
		return errors.New("conditional scale update requires a UID and resource version")
	}
	ctx, cancel := context.WithTimeout(ctx, scaleAPITimeout)
	defer cancel()

	scale := &autoscalingv1.Scale{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name, UID: target.UID, ResourceVersion: target.ResourceVersion},
		Spec:       autoscalingv1.ScaleSpec{Replicas: replicas},
	}
	var options metav1.UpdateOptions
	if dryRun {
		options.DryRun = []string{metav1.DryRunAll}
	}
	var result autoscalingv1.Scale
	// Applying is recorded before submission. A retry belongs to outcome recovery.
	err := s.client.AppsV1().RESTClient().Put().Namespace(namespace).Resource("deployments").Name(name).
		SubResource("scale").VersionedParams(&options, scheme.ParameterCodec).Body(scale).MaxRetries(0).Do(ctx).Into(&result)
	if err != nil {
		return fmt.Errorf("update Deployment scale %s/%s: %w", namespace, name, err)
	}
	if result.UID != target.UID || result.ResourceVersion == "" || result.Spec.Replicas != replicas {
		return fmt.Errorf("Deployment scale %s/%s response did not confirm requested state", namespace, name)
	}
	return nil
}

func (s *ScaleTarget) Verify(ctx context.Context, namespace, name string, uid types.UID, replicas int32) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, scaleAPITimeout)
	defer cancel()

	deployment, err := s.getDeployment(ctx, namespace, name)
	if err != nil {
		return false, err
	}
	status := deployment.Status
	return deployment.UID == uid && deployment.DeletionTimestamp.IsZero() && deployment.Spec.Replicas != nil &&
		*deployment.Spec.Replicas == replicas && status.ObservedGeneration >= deployment.Generation &&
		status.Replicas == replicas && status.UpdatedReplicas == replicas && status.AvailableReplicas == replicas, nil
}

func (s *ScaleTarget) getDeployment(ctx context.Context, namespace, name string) (*appsv1.Deployment, error) {
	var deployment appsv1.Deployment
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &deployment); err != nil {
		return nil, fmt.Errorf("get Deployment %s/%s: %w", namespace, name, err)
	}
	return &deployment, nil
}
