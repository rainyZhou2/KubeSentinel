package kubernetes

import (
	"context"
	"os"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestEnvironmentScaleSubresourcePreconditions(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run Kubernetes integration")
	}
	environment := &envtest.Environment{
		UseExistingCluster: ptr.To(false), BinaryAssetsDirectory: assets,
		ControlPlaneStartTimeout: 30 * time.Second, ControlPlaneStopTimeout: 15 * time.Second,
	}
	config, err := environment.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := environment.Stop(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	kube, err := clientset.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, autoscalingv2.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	reader, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	const namespace, name = "scale-tests", "backend"
	if _, err := kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	deployments := kube.AppsV1().Deployments(namespace)
	labels := map[string]string{"app": name}
	deployment, err := deployments.Create(ctx, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: name, Annotations: map[string]string{scaleOwnerAnnotation: "manual"}},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1), Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}, Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "backend", Image: "registry.k8s.io/pause:3.10"}}}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewScaleTarget(kube, reader)
	initial, err := adapter.Inspect(ctx, namespace, name)
	if err != nil || initial.UID != deployment.UID || initial.ResourceVersion != deployment.ResourceVersion || initial.Replicas != 1 || initial.ScaleOwner != "manual" || initial.Autoscaled {
		t.Fatalf("initial target mismatch: %+v, %v", initial, err)
	}
	if err := adapter.Update(ctx, namespace, name, initial, 3, true); err != nil {
		t.Fatalf("dry-run submission: %v", err)
	}
	state, err := adapter.Observe(ctx, namespace, name)
	if err != nil || state.Replicas != 1 || state.ResourceVersion != initial.ResourceVersion {
		t.Fatalf("dry-run mutated persisted scale: %+v, %v", state, err)
	}

	autoscalers := kube.AutoscalingV2().HorizontalPodAutoscalers(namespace)
	_, err = autoscalers.Create(ctx, &autoscalingv2.HorizontalPodAutoscaler{
		ObjectMeta: metav1.ObjectMeta{Name: "backend-hpa"},
		Spec: autoscalingv2.HorizontalPodAutoscalerSpec{
			MaxReplicas: 4, ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: name},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	owned, err := adapter.Inspect(ctx, namespace, name)
	if err != nil || !owned.Autoscaled {
		t.Fatalf("HPA ownership was missed: %+v, %v", owned, err)
	}
	if err := autoscalers.Delete(ctx, "backend-hpa", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}

	deployment.Annotations["test.kubeoperator.io/version"] = "2"
	if _, err := deployments.Update(ctx, deployment, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Update(ctx, namespace, name, initial, 3, false); !apierrors.IsConflict(err) {
		t.Fatalf("expected stale resource version conflict, got %v", err)
	}
	current, err := adapter.Inspect(ctx, namespace, name)
	if err != nil || current.Autoscaled || current.Replicas != 1 {
		t.Fatalf("current target mismatch: %+v, %v", current, err)
	}
	wrongTarget := current
	wrongTarget.UID = "replaced-deployment"
	if err := adapter.Update(ctx, namespace, name, wrongTarget, 3, false); !apierrors.IsConflict(err) {
		t.Fatalf("expected target UID conflict, got %v", err)
	}
	if err := adapter.Update(ctx, namespace, name, current, 3, false); err != nil {
		t.Fatalf("conditional scale submission: %v", err)
	}
	state, err = adapter.Observe(ctx, namespace, name)
	if err != nil || state.UID != current.UID || state.Replicas != 3 || state.ResourceVersion == current.ResourceVersion {
		t.Fatalf("conditional update did not persist: %+v, %v", state, err)
	}
	recovered, err := adapter.Verify(ctx, namespace, name, current.UID, 3)
	if err != nil || recovered {
		t.Fatalf("spec write was treated as rollout verification: %v, %v", recovered, err)
	}
	deployment, err = deployments.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deployment.Status = appsv1.DeploymentStatus{
		ObservedGeneration: deployment.Generation, Replicas: 3, UpdatedReplicas: 3, ReadyReplicas: 3, AvailableReplicas: 3,
	}
	if _, err := deployments.UpdateStatus(ctx, deployment, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	recovered, err = adapter.Verify(ctx, namespace, name, current.UID, 3)
	if err != nil || !recovered {
		t.Fatalf("reconciled rollout was not verified: %v, %v", recovered, err)
	}
}
