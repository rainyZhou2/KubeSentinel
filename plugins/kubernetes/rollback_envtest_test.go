package kubernetes

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestEnvironmentRollbackPatchesOnlyApprovedTemplate(t *testing.T) {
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
	reader, err := client.New(config, client.Options{Scheme: rollbackTestScheme(t)})
	if err != nil {
		t.Fatal(err)
	}
	deployment, history := rollbackFixtures()
	namespace, name := deployment.Namespace, deployment.Name
	if _, err := kube.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: namespace}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	deployments := kube.AppsV1().Deployments(namespace)
	deployment.UID, deployment.ResourceVersion = "", ""
	deployment, err = deployments.Create(ctx, deployment, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	deployment.Status = appsv1.DeploymentStatus{ObservedGeneration: deployment.Generation, Replicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	deployment, err = deployments.UpdateStatus(ctx, deployment, metav1.UpdateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	history.UID, history.ResourceVersion = "", ""
	history.OwnerReferences[0].UID = deployment.UID
	history, err = kube.AppsV1().ReplicaSets(namespace).Create(ctx, history, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	intent := rollbackIntent(t, history)
	var beforePatch func()
	var patches int
	patchConfig := rest.CopyConfig(config)
	patchConfig.Wrap(func(delegate http.RoundTripper) http.RoundTripper {
		return rollbackRoundTripFunc(func(request *http.Request) (*http.Response, error) {
			if request.Method == http.MethodPatch {
				patches++
				assertRollbackPatch(t, request, deployment.UID)
				if beforePatch != nil {
					beforePatch()
				}
			}
			return delegate.RoundTrip(request)
		})
	})
	patchClient, err := clientset.NewForConfig(patchConfig)
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewRollbackTarget(patchClient, reader)
	target, err := adapter.Inspect(ctx, namespace, name, intent)
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.Update(ctx, namespace, name, target, intent, true, nil); err != nil {
		t.Fatalf("dry run: %v", err)
	}
	current, err := deployments.Get(ctx, name, metav1.GetOptions{})
	if err != nil || current.ResourceVersion != target.ResourceVersion || current.Spec.Template.Spec.Containers[0].Image != "example.invalid/backend:2" {
		t.Fatalf("dry run mutated the Deployment: %+v, %v", current, err)
	}

	// This update races with the PATCH after its direct read, exercising the server precondition.
	beforePatch = func() {
		current.Annotations["test.kubeoperator.io/race"] = "newer-version"
		if _, err := deployments.Update(ctx, current, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	err = adapter.Update(ctx, namespace, name, target, intent, false, nil)
	if !apierrors.IsInvalid(err) && !apierrors.IsConflict(err) {
		t.Fatalf("racing resource version was not rejected by the server: %v", err)
	}
	beforePatch = nil
	current, err = deployments.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	current.Status.ObservedGeneration = current.Generation
	if _, err := deployments.UpdateStatus(ctx, current, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	target, err = adapter.Inspect(ctx, namespace, name, intent)
	if err != nil {
		t.Fatal(err)
	}
	if err := adapter.Update(ctx, namespace, name, target, intent, false, nil); err != nil {
		t.Fatalf("conditional update: %v", err)
	}
	if patches != 3 {
		t.Fatalf("expected exactly one patch per submission, got %d", patches)
	}
	current, err = deployments.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if current.UID != target.UID || current.ResourceVersion == target.ResourceVersion || *current.Spec.Replicas != 1 ||
		current.Status.ObservedGeneration >= current.Generation || current.Spec.Template.Spec.Containers[0].Image != "example.invalid/backend:1" ||
		current.Spec.Template.Labels["pod-template-hash"] != "" || current.Spec.Template.Annotations["team"] != "example" ||
		current.Annotations["test.kubeoperator.io/race"] != "newer-version" {
		t.Fatalf("unexpected persisted Deployment: %+v", current)
	}
	if verified, err := adapter.Verify(ctx, namespace, name, target.UID, intent); err != nil || verified {
		t.Fatalf("spec write was treated as rollout verification: %v, %v", verified, err)
	}
	current.Status = appsv1.DeploymentStatus{ObservedGeneration: current.Generation, Replicas: 1, UpdatedReplicas: 1, ReadyReplicas: 1, AvailableReplicas: 1}
	if _, err := deployments.UpdateStatus(ctx, current, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if verified, err := adapter.Verify(ctx, namespace, name, "replaced-deployment", intent); err != nil || verified {
		t.Fatalf("verified a different Deployment UID: %v, %v", verified, err)
	}
	if verified, err := adapter.Verify(ctx, namespace, name, target.UID, intent); err != nil || !verified {
		t.Fatalf("reconciled rollout was not verified: %v, %v", verified, err)
	}
}

func assertRollbackPatch(t *testing.T, request *http.Request, uid types.UID) {
	t.Helper()
	if got := request.Header.Get("Content-Type"); got != string(types.JSONPatchType) {
		t.Fatalf("expected JSON patch, got %q", got)
	}
	body, err := request.GetBody()
	if err != nil {
		t.Fatal(err)
	}
	defer body.Close()
	var operations []struct {
		Operation string          `json:"op"`
		Path      string          `json:"path"`
		Value     json.RawMessage `json:"value"`
	}
	if err := json.NewDecoder(body).Decode(&operations); err != nil {
		t.Fatal(err)
	}
	if len(operations) != 3 || operations[0].Operation != "test" || operations[0].Path != "/metadata/uid" ||
		string(operations[0].Value) != `"`+string(uid)+`"` || operations[1].Operation != "test" || operations[1].Path != "/metadata/resourceVersion" ||
		operations[2].Operation != "replace" || operations[2].Path != "/spec/template" {
		t.Fatalf("expected UID and resource version preconditions and a template replacement: %+v", operations)
	}
}
