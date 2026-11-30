package kubernetes

import (
	"context"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRunbookReadsCannotObserveReplacementAsPriorTarget(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	replacement := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "api", UID: "new"}}
	reader := RunbookTargetReader{Reader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(replacement).Build()}
	got, err := reader.ObserveTarget(context.Background(), api.TargetRef{Namespace: "prod", Name: "api", UID: "old", Kind: "Deployment", APIVersion: "apps/v1"})
	if err != nil || got.State != api.TargetChanged || got.ResourceVersion != "" {
		t.Fatalf("replacement details accepted: %#v, %v", got, err)
	}
}

func TestRunbookPodReadyRequiresCurrentStatus(t *testing.T) {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Generation: 2},
		Status: corev1.PodStatus{
			ObservedGeneration: 1,
			Conditions:         []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue, LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute))}},
		},
	}
	if got := observeRunbookPod(pod); got.State != api.TargetUnknown {
		t.Fatalf("stale generation reported as ready: %#v", got)
	}
	pod.Status.ObservedGeneration = 2
	pod.Status.Conditions[0].ObservedGeneration = 2
	if got := observeRunbookPod(pod); got.State != api.TargetReady {
		t.Fatalf("current Ready condition ignored: %#v", got)
	}
}

func TestRunbookClaimReportsPendingOrUnknownResize(t *testing.T) {
	pvc := &corev1.PersistentVolumeClaim{
		Spec: corev1.PersistentVolumeClaimSpec{
			VolumeName: "pv", Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("2Gi")}},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase: corev1.ClaimBound, Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
		},
	}
	if got := observeRunbookClaim(pvc); got.State != api.TargetNotReady {
		t.Fatalf("stale capacity accepted: %#v", got)
	}
	pvc.Status.Capacity[corev1.ResourceStorage] = resource.MustParse("2Gi")
	pvc.Status.Conditions = []corev1.PersistentVolumeClaimCondition{{Type: corev1.PersistentVolumeClaimFileSystemResizePending, Status: corev1.ConditionUnknown}}
	if got := observeRunbookClaim(pvc); got.State != api.TargetUnknown {
		t.Fatalf("unknown resize treated as observed recovery: %#v", got)
	}
}
