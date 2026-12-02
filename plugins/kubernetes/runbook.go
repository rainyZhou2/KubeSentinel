package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/runbook"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type RunbookStore struct {
	Reader client.Reader
	Writer client.Client
}

func (s RunbookStore) GetPolicy(ctx context.Context, namespace string) (*api.ReliabilityPolicy, error) {
	var policy api.ReliabilityPolicy
	if err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: api.NamespacePolicyName}, &policy); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &policy, nil
}

func (s RunbookStore) GetTemplate(ctx context.Context, namespace, name string) (*api.Runbook, error) {
	var template api.Runbook
	if err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &template); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	return &template, nil
}

func (s RunbookStore) GetRun(ctx context.Context, namespace, name string) (*api.RunbookRun, error) {
	var run api.RunbookRun
	if err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read RunbookRun: %w", err)
	}
	return &run, nil
}

func (s RunbookStore) CreateRun(ctx context.Context, run *api.RunbookRun) error {
	if err := s.Writer.Create(ctx, run); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return errors.Join(runbook.ErrAlreadyExists, err)
		}
		return fmt.Errorf("create RunbookRun: %w", err)
	}
	return nil
}

func (s RunbookStore) UpdateRunStatus(ctx context.Context, run *api.RunbookRun) error {
	if err := s.Writer.Status().Update(ctx, run); err != nil {
		return fmt.Errorf("update RunbookRun status: %w", err)
	}
	return nil
}

func (s RunbookStore) GetAction(ctx context.Context, namespace, name string) (*api.ActionRequest, error) {
	request, err := (ActionStore{Reader: s.Reader}).Request(ctx, namespace, name)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return request, err
}

func (s RunbookStore) CreateAction(ctx context.Context, request *api.ActionRequest) error {
	err := s.Writer.Create(ctx, request)
	if apierrors.IsAlreadyExists(err) {
		return errors.Join(runbook.ErrAlreadyExists, err)
	}
	return err
}

type RunbookTargetReader struct {
	Reader client.Reader
}

func (r RunbookTargetReader) ObserveTarget(ctx context.Context, target api.TargetRef) (api.RunbookObservation, error) {
	if target.Namespace == "" || target.Name == "" || target.UID == "" {
		return api.RunbookObservation{}, errors.New("Runbook target requires a namespaced identity")
	}
	var obj client.Object
	switch {
	case target.Kind == "Deployment" && target.APIVersion == "apps/v1":
		obj = &appsv1.Deployment{}
	case target.Kind == "Pod" && target.APIVersion == "v1":
		obj = &corev1.Pod{}
	case target.Kind == "PersistentVolumeClaim" && target.APIVersion == "v1":
		obj = &corev1.PersistentVolumeClaim{}
	default:
		return api.RunbookObservation{}, errors.New("Runbook target kind is unsupported")
	}
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: target.Namespace, Name: target.Name}, obj); err != nil {
		if apierrors.IsNotFound(err) {
			return api.RunbookObservation{State: api.TargetChanged, Reason: "TargetAbsent"}, nil
		}
		return api.RunbookObservation{}, fmt.Errorf("read Runbook target: %w", err)
	}
	if obj.GetUID() != target.UID || obj.GetNamespace() != target.Namespace ||
		obj.GetName() != target.Name || !obj.GetDeletionTimestamp().IsZero() {
		return api.RunbookObservation{State: api.TargetChanged, Reason: "TargetReplacedOrDeleting"}, nil
	}
	switch resource := obj.(type) {
	case *appsv1.Deployment:
		return observeRunbookDeployment(resource), nil
	case *corev1.Pod:
		return observeRunbookPod(resource), nil
	case *corev1.PersistentVolumeClaim:
		return observeRunbookClaim(resource), nil
	}
	return api.RunbookObservation{}, errors.New("unexpected Runbook target type")
}

func observeRunbookDeployment(obj *appsv1.Deployment) api.RunbookObservation {
	snapshot := deploymentSnapshot(obj)
	result := detection.DeploymentAvailability(snapshot, time.Now(), 0)
	state := api.TargetUnknown
	switch result.Outcome {
	case detection.Healthy:
		state = api.TargetReady
	case detection.Firing:
		state = api.TargetNotReady
	}
	return api.RunbookObservation{
		State: state, Reason: result.Reason, ResourceVersion: obj.ResourceVersion,
		Generation: obj.Generation, ObservedGeneration: obj.Status.ObservedGeneration,
	}
}

func observeRunbookPod(obj *corev1.Pod) api.RunbookObservation {
	observation := api.RunbookObservation{
		State: api.TargetUnknown, Reason: "PodReadinessUnknown", ResourceVersion: obj.ResourceVersion,
		Generation: obj.Generation, ObservedGeneration: obj.Status.ObservedGeneration,
	}
	if obj.Status.ObservedGeneration > 0 && stalePodGeneration(obj.Generation, obj.Status.ObservedGeneration) {
		observation.Reason = "GenerationPending"
		return observation
	}
	for _, condition := range obj.Status.Conditions {
		if condition.Type != corev1.PodReady {
			continue
		}
		if condition.ObservedGeneration > 0 {
			observation.ObservedGeneration = condition.ObservedGeneration
		}
		if stalePodGeneration(obj.Generation, observation.ObservedGeneration) || condition.LastTransitionTime.IsZero() || condition.LastTransitionTime.After(time.Now()) {
			return observation
		}
		switch condition.Status {
		case corev1.ConditionTrue:
			observation.State, observation.Reason = api.TargetReady, "PodReady"
		case corev1.ConditionFalse:
			observation.State, observation.Reason = api.TargetNotReady, "PodNotReady"
		}
		break
	}
	return observation
}

func stalePodGeneration(generation, observed int64) bool {
	return observed != generation && (observed > 0 || generation > 1)
}

func observeRunbookClaim(obj *corev1.PersistentVolumeClaim) api.RunbookObservation {
	observation := api.RunbookObservation{State: api.TargetUnknown, Reason: "ClaimBindingUnknown", ResourceVersion: obj.ResourceVersion, Generation: obj.Generation}
	if obj.Status.Phase == corev1.ClaimLost || obj.Status.Phase == corev1.ClaimPending {
		observation.State, observation.Reason = api.TargetNotReady, "ClaimNotBound"
		return observation
	}
	if obj.Status.Phase != corev1.ClaimBound || obj.Spec.VolumeName == "" {
		return observation
	}
	for _, condition := range obj.Status.Conditions {
		if condition.Type != corev1.PersistentVolumeClaimFileSystemResizePending && condition.Type != corev1.PersistentVolumeClaimResizing {
			continue
		}
		switch condition.Status {
		case corev1.ConditionTrue:
			observation.State, observation.Reason = api.TargetNotReady, "ClaimResizePending"
			return observation
		case corev1.ConditionUnknown:
			observation.Reason = "ClaimResizeUnknown"
			return observation
		}
	}
	request, requested := obj.Spec.Resources.Requests[corev1.ResourceStorage]
	capacity, recorded := obj.Status.Capacity[corev1.ResourceStorage]
	if !requested || !recorded {
		observation.Reason = "ClaimCapacityUnknown"
		return observation
	}
	if capacity.Cmp(request) < 0 {
		observation.State, observation.Reason = api.TargetNotReady, "ClaimCapacityBelowRequest"
		return observation
	}
	observation.State, observation.Reason = api.TargetReady, "ClaimBound"
	return observation
}
