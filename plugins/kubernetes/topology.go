package kubernetes

import (
	"context"
	"fmt"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/topology"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	replicaSetPages = 4
	podPages        = 8
)

type OwnershipCollector struct {
	Reader client.Reader
}

func (c OwnershipCollector) Collect(ctx context.Context, target api.TargetRef) (api.TopologySnapshot, error) {
	if target.Namespace == "" || target.Name == "" || target.UID == "" {
		return unknownTopology("TargetChanged"), nil
	}
	key := client.ObjectKey{Namespace: target.Namespace, Name: target.Name}
	var deployment appsv1.Deployment
	if err := c.Reader.Get(ctx, key, &deployment); err != nil {
		if apierrors.IsNotFound(err) {
			return unknownTopology("TargetChanged"), nil
		}
		return unknownTopology("SourceUnavailable"), fmt.Errorf("read ownership root: %w", err)
	}
	if deployment.UID != target.UID || !deployment.DeletionTimestamp.IsZero() {
		return unknownTopology("TargetChanged"), nil
	}

	opening := deploymentSnapshot(&deployment)
	if detection.DeploymentAvailability(opening, time.Now(), 0).Outcome != detection.Firing {
		return unknownTopology("OutageChanged"), nil
	}

	snapshot := api.TopologySnapshot{
		Quality: api.EvidenceComplete, Reason: "Collected", DeploymentGeneration: deployment.Generation,
		DeploymentResourceVersion: deployment.ResourceVersion,
	}
	root := identity("Deployment", &deployment)
	replicaSets := make(map[types.UID]api.ResourceIdentity)
	truncated := false
	rsComplete, rsVersion, err := scanPages(ctx, c.Reader, target.Namespace, replicaSetPages,
		func(list *appsv1.ReplicaSetList) []appsv1.ReplicaSet { return list.Items },
		func(set appsv1.ReplicaSet) {
			owner := controllerOwner(&set, root.Kind, target.Namespace)
			if owner == nil || owner.UID != root.UID || owner.Name != root.Name {
				return
			}
			if len(replicaSets) >= topology.MaxReplicaSets {
				truncated = true
				return
			}
			ref := identity("ReplicaSet", &set)
			replicaSets[ref.UID] = ref
			snapshot.Edges = append(snapshot.Edges, ownership(root, ref, set.ResourceVersion))
		})
	if err != nil {
		return unknownTopology("SourceUnavailable"), fmt.Errorf("list ReplicaSets: %w", err)
	}
	snapshot.ReplicaSetsResourceVersion = rsVersion

	podsComplete := true
	if len(replicaSets) != 0 {
		podsComplete, snapshot.PodsResourceVersion, err = scanPages(ctx, c.Reader, target.Namespace, podPages,
			func(list *corev1.PodList) []corev1.Pod { return list.Items },
			func(pod corev1.Pod) {
				owner := controllerOwner(&pod, "ReplicaSet", target.Namespace)
				if owner == nil {
					return
				}
				parent, ok := replicaSets[owner.UID]
				if !ok || owner.Name != parent.Name {
					return
				}
				if len(snapshot.Pods) >= topology.MaxPods {
					truncated = true
					return
				}
				snapshot.Edges = append(snapshot.Edges, ownership(parent, identity("Pod", &pod), pod.ResourceVersion))
				snapshot.Pods = append(snapshot.Pods, podEvidence(pod))
			})
		if err != nil {
			return unknownTopology("SourceUnavailable"), fmt.Errorf("list Pods: %w", err)
		}
	}

	var latest appsv1.Deployment
	if err := c.Reader.Get(ctx, key, &latest); err != nil {
		if apierrors.IsNotFound(err) {
			return unknownTopology("TargetChanged"), nil
		}
		return unknownTopology("SourceUnavailable"), fmt.Errorf("recheck ownership root: %w", err)
	}
	if latest.UID != target.UID || latest.Generation != deployment.Generation || !latest.DeletionTimestamp.IsZero() {
		return unknownTopology("TargetChanged"), nil
	}

	closing := deploymentSnapshot(&latest)
	if !opening.AvailabilitySince.Equal(closing.AvailabilitySince) ||
		detection.DeploymentAvailability(closing, time.Now(), 0).Outcome != detection.Firing {
		return unknownTopology("OutageChanged"), nil
	}

	if !rsComplete || !podsComplete {
		snapshot.Quality, snapshot.Reason = api.EvidencePartial, "PageBudgetExceeded"
	} else if truncated {
		snapshot.Quality, snapshot.Reason = api.EvidencePartial, "EvidenceLimitExceeded"
	}
	return snapshot, nil
}

func unknownTopology(reason string) api.TopologySnapshot {
	return api.TopologySnapshot{Quality: api.EvidenceUnknown, Reason: reason}
}

func controllerOwner(object client.Object, kind, namespace string) *metav1.OwnerReference {
	owner := metav1.GetControllerOfNoCopy(object)
	if object.GetNamespace() != namespace || object.GetUID() == "" || owner == nil || owner.Kind != kind || owner.UID == "" {
		return nil
	}
	version, err := schema.ParseGroupVersion(owner.APIVersion)
	if err != nil || version.Group != "apps" || version.Version == "" {
		return nil
	}
	return owner
}

func identity(kind string, object client.Object) api.ResourceIdentity {
	return api.ResourceIdentity{Kind: kind, Name: object.GetName(), UID: object.GetUID()}
}

func ownership(owner, dependent api.ResourceIdentity, version string) api.OwnershipEdge {
	return api.OwnershipEdge{Owner: owner, Dependent: dependent, Source: "ownerReferences.controller", DependentResourceVersion: version}
}

func podEvidence(pod corev1.Pod) api.PodEvidence {
	evidence := api.PodEvidence{
		UID: pod.UID, Inactive: !pod.DeletionTimestamp.IsZero() || pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed,
	}
	for _, condition := range pod.Status.Conditions {
		switch condition.Type {
		case corev1.PodScheduled:
			evidence.Scheduled = condition.Status == corev1.ConditionTrue
			evidence.SchedulingBlocked = condition.Status == corev1.ConditionFalse && condition.Reason == corev1.PodReasonUnschedulable
		case corev1.PodReady:
			evidence.Ready = condition.Status == corev1.ConditionTrue
		}
	}
	evidence.ImagePullBlocked = blockedImagePull(pod.Status.InitContainerStatuses) || blockedImagePull(pod.Status.ContainerStatuses)
	return evidence
}

func blockedImagePull(containers []corev1.ContainerStatus) bool {
	for _, container := range containers {
		if waiting := container.State.Waiting; waiting != nil && (waiting.Reason == "ErrImagePull" || waiting.Reason == "ImagePullBackOff" || waiting.Reason == "ErrImageNeverPull") {
			return true
		}
	}
	return false
}
