package kubernetes

import (
	"context"
	"fmt"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/topology"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestOwnershipCollectorRequiresControllerUIDAndNamespace(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, corev1.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	deployment := unavailableDeployment()
	rs := &appsv1.ReplicaSet{ObjectMeta: owned("prod", "current-set", "rs-current", "Deployment", "api", "current")}
	old := &appsv1.ReplicaSet{ObjectMeta: owned("prod", "old-set", "rs-old", "Deployment", "api", "old")}
	pod := &corev1.Pod{ObjectMeta: owned("prod", "current-pod", "pod-current", "ReplicaSet", rs.Name, rs.UID)}
	pod.Spec.Containers = []corev1.Container{{Name: "main", Image: "private.internal/workload"}}
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		Name: "main", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff", Message: "Do not persist this message"}},
	}}
	outside := &corev1.Pod{ObjectMeta: owned("outside", "outside-pod", "pod-outside", "ReplicaSet", rs.Name, rs.UID)}
	oldPod := &corev1.Pod{ObjectMeta: owned("prod", "old-pod", "pod-old", "ReplicaSet", old.Name, old.UID)}
	wrongOwner := &corev1.Pod{ObjectMeta: owned("prod", "wrong-owner", "pod-wrong", "ReplicaSet", rs.Name, "different-uid")}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment, rs, old, pod, outside, oldPod, wrongOwner).Build()
	collector := OwnershipCollector{Reader: reader}
	target := api.TargetRef{Namespace: "prod", Name: "api", UID: "current"}
	snapshot, err := collector.Collect(context.Background(), target)
	if err != nil || snapshot.Quality != api.EvidenceComplete || len(snapshot.Edges) != 2 || len(snapshot.Pods) != 1 ||
		snapshot.Pods[0].UID != pod.UID || !snapshot.Pods[0].ImagePullBlocked {
		t.Fatalf("snapshot %#v; error %v", snapshot, err)
	}
	target.UID = "old"
	result, err := collector.Collect(context.Background(), target)
	if err != nil || result.Quality != api.EvidenceUnknown || len(result.Edges) != 0 {
		t.Fatalf("expected unknown for reused name: %#v; %v", result, err)
	}
}

func owned(namespace, name string, uid types.UID, ownerKind, ownerName string, ownerUID types.UID) metav1.ObjectMeta {
	return metav1.ObjectMeta{Namespace: namespace, Name: name, UID: uid, ResourceVersion: "1", OwnerReferences: []metav1.OwnerReference{
		{APIVersion: "apps/v1", Kind: ownerKind, Name: ownerName, UID: ownerUID, Controller: ptr.To(true)},
	}}
}

func TestScanBoundsEmptyContinuationPages(t *testing.T) {
	calls := 0
	reader := pagedReader{list: func(_ context.Context, list client.ObjectList, _ ...client.ListOption) error {
		calls++
		list.(*corev1.PodList).Continue = "still-more"
		return nil
	}}
	complete, _, err := scanPages(context.Background(), reader, "prod", 3, func(list *corev1.PodList) []corev1.Pod { return list.Items }, func(corev1.Pod) {})
	if err != nil || complete || calls != 3 {
		t.Fatalf("complete=%t, calls=%d, err=%v", complete, calls, err)
	}
}

type pagedReader struct {
	client.Reader
	list func(context.Context, client.ObjectList, ...client.ListOption) error
}

func (r pagedReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return r.list(ctx, list, opts...)
}

func TestPodImageFailureWithPullPolicyNeverIsEvidence(t *testing.T) {
	pod := corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{
		State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ErrImageNeverPull"}},
	}}}}
	if !podEvidence(pod).ImagePullBlocked {
		t.Fatal("image missing when pull policy is Never was not captured")
	}
}

func unavailableDeployment() *appsv1.Deployment {
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "api", UID: "current", Generation: 2},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 2, Conditions: []appsv1.DeploymentCondition{{
			Type: appsv1.DeploymentAvailable, Status: corev1.ConditionFalse,
			LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute)),
		}}},
	}
}

func TestCollectionDiscardsSnapshotIfRootRecoversDuringList(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	deployment := unavailableDeployment()
	gets := 0
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(deployment).WithInterceptorFuncs(interceptor.Funcs{
		Get: func(ctx context.Context, kube client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
			if err := kube.Get(ctx, key, object, options...); err != nil {
				return err
			}
			gets++
			if gets == 2 {
				current := object.(*appsv1.Deployment)
				current.Status.AvailableReplicas = 1
				current.Status.Conditions[0].Status = corev1.ConditionTrue
			}
			return nil
		},
	}).Build()
	collector := OwnershipCollector{Reader: reader}
	target := api.TargetRef{Namespace: deployment.Namespace, Name: deployment.Name, UID: deployment.UID}
	snapshot, err := collector.Collect(context.Background(), target)
	if err != nil || snapshot.Quality != api.EvidenceUnknown || len(snapshot.Edges) != 0 {
		t.Fatalf("recovery should invalidate the sample: %#v, %v", snapshot, err)
	}
}

func TestOwnershipCollectorMarksTruncatedEvidencePartial(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, corev1.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	deployment := unavailableDeployment()
	set := &appsv1.ReplicaSet{ObjectMeta: owned("prod", "rs", "rs-uid", "Deployment", deployment.Name, deployment.UID)}
	objects := []client.Object{deployment, set}
	for i := range topology.MaxPods + 1 {
		name := fmt.Sprintf("pod-%02d", i)
		objects = append(objects, &corev1.Pod{ObjectMeta: owned("prod", name, types.UID(name), "ReplicaSet", set.Name, set.UID)})
	}
	collector := OwnershipCollector{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()}
	target := api.TargetRef{Namespace: deployment.Namespace, Name: deployment.Name, UID: deployment.UID}
	snapshot, err := collector.Collect(context.Background(), target)
	if err != nil || snapshot.Quality != api.EvidencePartial || snapshot.Reason != "EvidenceLimitExceeded" ||
		len(snapshot.Pods) != topology.MaxPods || len(snapshot.Edges) != topology.MaxPods+1 {
		t.Fatalf("bounded partial snapshot: quality %s, reason %s, pods %d, edges %d, err %v",
			snapshot.Quality, snapshot.Reason, len(snapshot.Pods), len(snapshot.Edges), err)
	}
}
