package kubernetes

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	inventoryPages       = 8
	maxClusterReferences = 128
	maxEndpointTargets   = 8192
	maxPodClaims         = 64
)

type InventoryReader struct {
	Reader client.Reader
}

func (r InventoryReader) ReadInventory(ctx context.Context, clusterID, namespace string, opts observation.InventoryOptions) (observation.Inventory, error) {
	if clusterID == "" || len(validation.IsDNS1123Label(namespace)) != 0 {
		return observation.Inventory{}, errors.New("inventory requires a cluster ID and a valid explicit namespace")
	}
	inventory := observation.Inventory{ClusterID: clusterID, Namespace: namespace, StartedAt: time.Now().UTC()}
	var errs []error
	errs = append(errs, inventoryList(ctx, r.Reader, &inventory, "Deployment",
		func(list *appsv1.DeploymentList) []appsv1.Deployment { return list.Items },
		func(item *appsv1.Deployment) bool {
			inventory.Deployments = append(inventory.Deployments, observation.Workload{Ref: objectRef("Deployment", item), Deployment: deploymentSnapshot(item)})
			return true
		}))
	errs = append(errs, inventoryList(ctx, r.Reader, &inventory, "ReplicaSet",
		func(list *appsv1.ReplicaSetList) []appsv1.ReplicaSet { return list.Items },
		func(item *appsv1.ReplicaSet) bool {
			inventory.ReplicaSets = append(inventory.ReplicaSets, observation.ReplicaSet{Ref: objectRef("ReplicaSet", item), Owner: ownerRef(item, "Deployment", "apps")})
			return true
		}))
	errs = append(errs, inventoryList(ctx, r.Reader, &inventory, "Pod",
		func(list *corev1.PodList) []corev1.Pod { return list.Items },
		func(item *corev1.Pod) bool {
			pod, complete := normalizePod(item, opts.Topology)
			inventory.Pods = append(inventory.Pods, pod)
			return complete
		}))
	errs = append(errs, inventoryList(ctx, r.Reader, &inventory, "PersistentVolumeClaim",
		func(list *corev1.PersistentVolumeClaimList) []corev1.PersistentVolumeClaim { return list.Items },
		func(item *corev1.PersistentVolumeClaim) bool {
			inventory.Claims = append(inventory.Claims, normalizeClaim(item))
			return true
		}))
	if opts.Topology {
		errs = append(errs, r.addWorkloads(ctx, &inventory), r.addRouting(ctx, &inventory))
	}
	if opts.ClusterReferences {
		errs = append(errs, r.addClusterReferences(ctx, &inventory))
	} else if opts.Topology {
		inventory.Coverage = append(inventory.Coverage,
			observation.Coverage{Kind: "Node", Quality: observation.Disabled},
			observation.Coverage{Kind: "PersistentVolume", Quality: observation.Disabled})
	}
	inventory.ObservedAt = time.Now().UTC()
	return inventory, errors.Join(errs...)
}

func inventoryList[T any, L interface {
	*T
	client.ObjectList
	metav1.ListInterface
}, I any](
	ctx context.Context, reader client.Reader, out *observation.Inventory, kind string, items func(L) []I, visit func(*I) bool,
) error {
	completeItems := true
	completePages, version, err := scanPages(ctx, reader, out.Namespace, inventoryPages, items, func(item I) {
		if !visit(&item) {
			completeItems = false
		}
	})
	quality := observation.Complete
	switch {
	case err != nil && version == "":
		quality = observation.Unknown
	case !completePages || !completeItems:
		quality = observation.Partial
	}
	out.Coverage = append(out.Coverage, observation.Coverage{Kind: kind, Quality: quality, ResourceVersion: version})
	if err != nil {
		return fmt.Errorf("list %s in %s: %w", kind, out.Namespace, err)
	}
	return nil
}

func (r InventoryReader) addWorkloads(ctx context.Context, out *observation.Inventory) error {
	return errors.Join(
		inventoryList(ctx, r.Reader, out, "StatefulSet", func(list *appsv1.StatefulSetList) []appsv1.StatefulSet { return list.Items },
			func(item *appsv1.StatefulSet) bool {
				out.OtherWorkloads = append(out.OtherWorkloads, observation.OwnedResource{Ref: objectRef("StatefulSet", item)})
				return true
			}),
		inventoryList(ctx, r.Reader, out, "DaemonSet", func(list *appsv1.DaemonSetList) []appsv1.DaemonSet { return list.Items },
			func(item *appsv1.DaemonSet) bool {
				out.OtherWorkloads = append(out.OtherWorkloads, observation.OwnedResource{Ref: objectRef("DaemonSet", item)})
				return true
			}),
		inventoryList(ctx, r.Reader, out, "CronJob", func(list *batchv1.CronJobList) []batchv1.CronJob { return list.Items },
			func(item *batchv1.CronJob) bool {
				out.OtherWorkloads = append(out.OtherWorkloads, observation.OwnedResource{Ref: objectRef("CronJob", item)})
				return true
			}),
		inventoryList(ctx, r.Reader, out, "Job", func(list *batchv1.JobList) []batchv1.Job { return list.Items },
			func(item *batchv1.Job) bool {
				out.OtherWorkloads = append(out.OtherWorkloads, observation.OwnedResource{
					Ref: objectRef("Job", item), Owner: ownerRef(item, "CronJob", "batch"),
				})
				return true
			}),
	)
}

func (r InventoryReader) addRouting(ctx context.Context, inventory *observation.Inventory) error {
	serviceErr := inventoryList(ctx, r.Reader, inventory, "Service",
		func(list *corev1.ServiceList) []corev1.Service { return list.Items },
		func(item *corev1.Service) bool {
			inventory.Services = append(inventory.Services, objectRef("Service", item))
			return true
		})
	remaining := maxEndpointTargets
	sliceErr := inventoryList(ctx, r.Reader, inventory, "EndpointSlice",
		func(list *discoveryv1.EndpointSliceList) []discoveryv1.EndpointSlice { return list.Items },
		func(item *discoveryv1.EndpointSlice) bool {
			slice := observation.EndpointSlice{
				Ref: objectRef("EndpointSlice", item), Owner: ownerRef(item, "Service", ""),
				ServiceName: item.Labels[discoveryv1.LabelServiceName],
			}
			complete := true
			for _, endpoint := range item.Endpoints {
				ref := endpoint.TargetRef
				if ref == nil || ref.Kind != "Pod" || ref.Namespace != inventory.Namespace || ref.UID == "" || (ref.APIVersion != "" && ref.APIVersion != "v1") {
					continue
				}
				if remaining == 0 {
					complete = false
					break
				}
				remaining--
				slice.Endpoints = append(slice.Endpoints, observation.Endpoint{Target: coreRef(ref), Ready: endpoint.Conditions.Ready})
			}
			inventory.EndpointSlices = append(inventory.EndpointSlices, slice)
			return complete
		})
	return errors.Join(serviceErr, sliceErr)
}

func objectRef(kind string, object client.Object) observation.Ref {
	return observation.Ref{Kind: kind, Namespace: object.GetNamespace(), Name: object.GetName(), UID: string(object.GetUID())}
}

func coreRef(ref *corev1.ObjectReference) observation.Ref {
	if ref == nil {
		return observation.Ref{}
	}
	return observation.Ref{Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name, UID: string(ref.UID)}
}

func ownerRef(object client.Object, kind, group string) observation.Ref {
	owner := metav1.GetControllerOfNoCopy(object)
	if owner == nil || owner.Kind != kind || owner.UID == "" {
		return observation.Ref{}
	}
	version, err := schema.ParseGroupVersion(owner.APIVersion)
	if err != nil || version.Group != group || version.Version == "" {
		return observation.Ref{}
	}
	return observation.Ref{Kind: owner.Kind, Namespace: object.GetNamespace(), Name: owner.Name, UID: string(owner.UID)}
}

func normalizeClaim(item *corev1.PersistentVolumeClaim) observation.Claim {
	claim := observation.Claim{Ref: objectRef("PersistentVolumeClaim", item), VolumeName: item.Spec.VolumeName}
	for _, condition := range item.Status.Conditions {
		if condition.Type == corev1.PersistentVolumeClaimFileSystemResizePending && condition.Status == corev1.ConditionTrue {
			claim.ResizePending = true
		}
	}
	return claim
}

func podController(pod *corev1.Pod) observation.Ref {
	owner := metav1.GetControllerOfNoCopy(pod)
	if owner != nil {
		switch owner.Kind {
		case "ReplicaSet", "StatefulSet", "DaemonSet":
			return ownerRef(pod, owner.Kind, "apps")
		case "Job":
			return ownerRef(pod, owner.Kind, "batch")
		}
	}
	return observation.Ref{}
}

func normalizePod(item *corev1.Pod, linkClaims bool) (observation.Pod, bool) {
	pod := observation.Pod{
		Ref: objectRef("Pod", item), Owner: podController(item), NodeName: item.Spec.NodeName,
		Inactive: !item.DeletionTimestamp.IsZero() || item.Status.Phase == corev1.PodFailed || item.Status.Phase == corev1.PodSucceeded,
		Deleting: !item.DeletionTimestamp.IsZero(), Failed: item.Status.Phase == corev1.PodFailed,
	}
	for _, condition := range item.Status.Conditions {
		if condition.Type == corev1.PodReady {
			pod.Ready = condition.Status == corev1.ConditionTrue
		}
		if condition.Type == corev1.PodScheduled && condition.Status == corev1.ConditionFalse && condition.Reason == corev1.PodReasonUnschedulable {
			pod.UnschedulableSince = condition.LastTransitionTime.Time
		}
	}
	for _, group := range [][]corev1.ContainerStatus{item.Status.InitContainerStatuses, item.Status.ContainerStatuses} {
		for _, container := range group {
			if waiting := container.State.Waiting; waiting != nil && waiting.Reason == "CrashLoopBackOff" {
				pod.CrashLoop = true
			}
			current, previous := container.State.Terminated, container.LastTerminationState.Terminated
			if container.RestartCount >= 2 && current != nil && previous != nil && current.ExitCode != 0 && previous.ExitCode != 0 &&
				current.FinishedAt.After(previous.FinishedAt.Time) && previous.FinishedAt.After(pod.PreviousFailureAt) {
				pod.PreviousFailureAt = previous.FinishedAt.Time
				pod.LastFailureAt = current.FinishedAt.Time
			}
			for _, state := range []corev1.ContainerState{container.State, container.LastTerminationState} {
				if term := state.Terminated; term != nil && term.Reason == "OOMKilled" && term.FinishedAt.After(pod.LastOOMAt) {
					pod.LastOOMAt = term.FinishedAt.Time
				}
			}
		}
	}
	if !linkClaims {
		return pod, true
	}
	for _, volume := range item.Spec.Volumes {
		claim := ""
		if volume.PersistentVolumeClaim != nil {
			claim = volume.PersistentVolumeClaim.ClaimName
		}
		if claim != "" && !slices.Contains(pod.Claims, claim) {
			if len(pod.Claims) == maxPodClaims {
				return pod, false
			}
			pod.Claims = append(pod.Claims, claim)
		}
	}
	return pod, true
}

func (r InventoryReader) addClusterReferences(ctx context.Context, inventory *observation.Inventory) error {
	nodes, volumes := map[string]struct{}{}, map[string]struct{}{}
	for _, pod := range inventory.Pods {
		if pod.NodeName != "" {
			nodes[pod.NodeName] = struct{}{}
		}
	}
	for _, claim := range inventory.Claims {
		if claim.VolumeName != "" {
			volumes[claim.VolumeName] = struct{}{}
		}
	}
	nodeErr := collectReferences(ctx, r.Reader, inventory, "Node", inventory.Quality("Pod"), nodes, func(item *corev1.Node) {
		node := observation.Node{Ref: objectRef("Node", item)}
		for _, condition := range item.Status.Conditions {
			if condition.Type == corev1.NodeReady {
				switch condition.Status {
				case corev1.ConditionFalse:
					node.NotReadySince = condition.LastTransitionTime.Time
				case corev1.ConditionUnknown:
					node.UnreachableSince = condition.LastTransitionTime.Time
				}
			}
		}
		inventory.Nodes = append(inventory.Nodes, node)
	})
	volumeErr := collectReferences(ctx, r.Reader, inventory, "PersistentVolume", inventory.Quality("PersistentVolumeClaim"), volumes, func(item *corev1.PersistentVolume) {
		ref := coreRef(item.Spec.ClaimRef)
		if item.Spec.ClaimRef != nil && ref.Kind == "" {
			ref.Kind = "PersistentVolumeClaim"
		}
		if ref.Namespace != inventory.Namespace {
			return
		}
		inventory.Volumes = append(inventory.Volumes, observation.Volume{Ref: objectRef("PersistentVolume", item), Claim: ref})
	})
	return errors.Join(nodeErr, volumeErr)
}

func collectReferences[T any, P interface {
	*T
	client.Object
}](ctx context.Context, reader client.Reader, inventory *observation.Inventory, kind, parentQuality string, names map[string]struct{}, visit func(P)) error {
	ordered := make([]string, 0, len(names))
	for name := range names {
		ordered = append(ordered, name)
	}
	slices.Sort(ordered)
	quality := observation.Complete
	if len(ordered) > maxClusterReferences {
		ordered = ordered[:maxClusterReferences]
		quality = observation.Partial
	}
	var readErr error
	for _, name := range ordered {
		item := P(new(T))
		err := reader.Get(ctx, client.ObjectKey{Name: name}, item)
		if apierrors.IsNotFound(err) {
			quality = observation.Partial
			continue
		}
		if err != nil {
			quality = observation.Unknown
			readErr = fmt.Errorf("read referenced %s: %w", kind, err)
			break
		}
		visit(item)
	}
	if parentQuality == observation.Unknown || (parentQuality == observation.Partial && quality == observation.Complete) {
		quality = parentQuality
	}
	inventory.Coverage = append(inventory.Coverage, observation.Coverage{Kind: kind, Quality: quality})
	return readErr
}
