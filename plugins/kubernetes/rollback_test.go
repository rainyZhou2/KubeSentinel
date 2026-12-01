package kubernetes

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"testing"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/intstr"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const (
	rollbackTestNamespace = "rollback-tests"
	rollbackTestName      = "backend"
)

func TestRollbackTemplateDigestPinsTemplateWithoutControllerHash(t *testing.T) {
	_, history := rollbackFixtures()
	approved, err := RollbackTemplateDigest(history.Spec.Template)
	if err != nil || !regexp.MustCompile(`^[0-9a-f]{64}$`).MatchString(approved) {
		t.Fatalf("expected a SHA-256 digest, got %q, %v", approved, err)
	}
	if history.Spec.Template.Labels["pod-template-hash"] != "older" {
		t.Fatal("digest changed the source template")
	}
	delete(history.Spec.Template.Labels, "pod-template-hash")
	withoutHash, err := RollbackTemplateDigest(history.Spec.Template)
	if err != nil || withoutHash != approved {
		t.Fatalf("controller label changed the approved digest: %q, %v", withoutHash, err)
	}
	history.Spec.Template.Spec.Containers[0].Image = "example.invalid/backend:3"
	changed, err := RollbackTemplateDigest(history.Spec.Template)
	if err != nil || changed == approved {
		t.Fatalf("a different image must require a new digest: %q, %v", changed, err)
	}
}

func TestRollbackInspectRequiresPinnedHistoryAndSafeRollout(t *testing.T) {
	tests := []struct {
		name   string
		change func(*appsv1.Deployment, *appsv1.ReplicaSet, *api.RollbackIntent)
	}{
		{name: "safe percentage rounding"},
		{name: "missing history", change: func(_ *appsv1.Deployment, _ *appsv1.ReplicaSet, intent *api.RollbackIntent) {
			intent.ReplicaSetName = "missing"
		}},
		{name: "replaced history", change: func(_ *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			history.UID = "replacement"
		}},
		{name: "unowned history", change: func(_ *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			history.OwnerReferences[0].UID = "another-deployment"
		}},
		{name: "non-controller owner", change: func(_ *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			history.OwnerReferences[0].Controller = ptr.To(false)
		}},
		{name: "deleting history", change: func(_ *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deleting := metav1.Now()
			history.DeletionTimestamp = &deleting
			history.Finalizers = []string{"test.kubeoperator.io/hold"}
		}},
		{name: "changed history revision", change: func(_ *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			history.Annotations["deployment.kubernetes.io/revision"] = "5"
		}},
		{name: "active revision", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Annotations["deployment.kubernetes.io/revision"] = "6"
		}},
		{name: "changed template", change: func(_ *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			history.Spec.Template.Spec.Containers[0].Image = "example.invalid/backend:3"
		}},
		{name: "already current", change: func(deployment *appsv1.Deployment, history *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Spec.Template = *history.Spec.Template.DeepCopy()
		}},
		{name: "managed rollout", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Annotations["reliability.kubeoperator.io/rollout-owner"] = "gitops"
		}},
		{name: "paused rollout", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Spec.Paused = true
		}},
		{name: "recreate strategy", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Spec.Strategy = appsv1.DeploymentStrategy{Type: appsv1.RecreateDeploymentStrategyType}
		}},
		{name: "can reduce availability", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Spec.Strategy.RollingUpdate.MaxUnavailable = ptr.To(intstr.FromString("100%"))
		}},
		{name: "cannot surge", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Spec.Strategy.RollingUpdate.MaxSurge = ptr.To(intstr.FromInt32(0))
		}},
		{name: "no desired replicas", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Spec.Replicas = ptr.To[int32](0)
		}},
		{name: "no available replicas", change: func(deployment *appsv1.Deployment, _ *appsv1.ReplicaSet, _ *api.RollbackIntent) {
			deployment.Status.AvailableReplicas = 0
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			deployment, history := rollbackFixtures()
			intent := rollbackIntent(t, history)
			if test.change != nil {
				test.change(deployment, history, &intent)
			}
			reader := fake.NewClientBuilder().WithScheme(rollbackTestScheme(t)).WithObjects(deployment, history).Build()
			target, err := NewRollbackTarget(nil, reader).Inspect(t.Context(), deployment.Namespace, deployment.Name, intent)
			if test.change != nil {
				if !errors.Is(err, action.ErrRollbackDenied) {
					t.Fatalf("expected a definite denial, got target %+v, error %v", target, err)
				}
				return
			}
			if err != nil || target.UID != deployment.UID || target.ResourceVersion != deployment.ResourceVersion || target.Replicas != 1 {
				t.Fatalf("safe rollback target mismatch: %+v, %v", target, err)
			}
		})
	}
}

func TestRollbackUpdateDeniesChangedSourceBeforeSubmission(t *testing.T) {
	deployment, history := rollbackFixtures()
	intent := rollbackIntent(t, history)
	reader := fake.NewClientBuilder().WithScheme(rollbackTestScheme(t)).WithObjects(deployment, history).Build()
	adapter := NewRollbackTarget(nil, reader)
	target, err := adapter.Inspect(t.Context(), deployment.Namespace, deployment.Name, intent)
	if err != nil {
		t.Fatal(err)
	}
	history.Spec.Template.Spec.Containers[0].Image = "example.invalid/backend:3"
	if err := reader.Update(t.Context(), history); err != nil {
		t.Fatal(err)
	}
	if err := adapter.Update(t.Context(), deployment.Namespace, deployment.Name, target, intent, false, nil); !errors.Is(err, action.ErrRollbackDenied) {
		t.Fatalf("changed source was not denied before submission: %v", err)
	}
}

func TestRollbackInspectReportsTransientReadFailure(t *testing.T) {
	deployment, history := rollbackFixtures()
	intent := rollbackIntent(t, history)
	readFailure := errors.New("connection lost")
	adapter := NewRollbackTarget(nil, rollbackReaderWithError{err: readFailure})
	_, err := adapter.Inspect(t.Context(), deployment.Namespace, deployment.Name, intent)
	if !errors.Is(err, readFailure) || errors.Is(err, action.ErrRollbackDenied) {
		t.Fatalf("read failure was converted into a permanent denial: %v", err)
	}
}

func TestRollbackInspectKeepsMissingDeploymentDistinctFromInvalidHistory(t *testing.T) {
	deployment, history := rollbackFixtures()
	intent := rollbackIntent(t, history)
	reader := fake.NewClientBuilder().WithScheme(rollbackTestScheme(t)).WithObjects(history).Build()
	adapter := NewRollbackTarget(nil, reader)
	_, err := adapter.Inspect(t.Context(), deployment.Namespace, deployment.Name, intent)
	if !apierrors.IsNotFound(err) || !errors.Is(err, action.ErrRollbackDenied) {
		t.Fatalf("expected a definite denial identifying the missing Deployment: %v", err)
	}
}

func TestRollbackUpdateDoesNotRetryThrottledPatch(t *testing.T) {
	throttled := apierrors.NewTooManyRequests("throttled", 0).ErrStatus
	err, submissions := rollbackResponse(t, http.StatusTooManyRequests, throttled)
	if !apierrors.IsTooManyRequests(err) || submissions != 1 {
		t.Fatalf("expected one throttled submission, got %d with error %v", submissions, err)
	}
}

func TestRollbackUpdateReportsUnapprovedTemplateInSuccessfulResponse(t *testing.T) {
	mutated, _ := rollbackFixtures()
	mutated.TypeMeta = metav1.TypeMeta{APIVersion: "apps/v1", Kind: "Deployment"}
	mutated.ResourceVersion = "12"
	mutated.Spec.Template.Spec.Containers[0].Image = "example.invalid/backend:unapproved"
	err, submissions := rollbackResponse(t, http.StatusOK, mutated)
	if err == nil || errors.Is(err, action.ErrRollbackDenied) || submissions != 1 {
		t.Fatalf("expected one submission with uncertain outcome, got %d with error %v", submissions, err)
	}
}

func rollbackResponse(t *testing.T, statusCode int, body any) (error, int) {
	t.Helper()
	deployment, history := rollbackFixtures()
	intent := rollbackIntent(t, history)
	reader := fake.NewClientBuilder().WithScheme(rollbackTestScheme(t)).WithObjects(deployment, history).Build()
	responseBody, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	submissions := 0
	kube, err := clientset.NewForConfig(&rest.Config{
		Host: "https://cluster.invalid",
		Transport: rollbackRoundTripFunc(func(request *http.Request) (*http.Response, error) {
			submissions++
			return &http.Response{
				StatusCode: statusCode, Request: request,
				Header: http.Header{"Content-Type": {"application/json"}, "Retry-After": {"0"}},
				Body:   io.NopCloser(bytes.NewReader(responseBody)),
			}, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	adapter := NewRollbackTarget(kube, reader)
	target, err := adapter.Inspect(t.Context(), deployment.Namespace, deployment.Name, intent)
	if err != nil {
		t.Fatal(err)
	}
	err = adapter.Update(t.Context(), deployment.Namespace, deployment.Name, target, intent, false, nil)
	return err, submissions
}

type rollbackRoundTripFunc func(*http.Request) (*http.Response, error)

func (f rollbackRoundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return f(request)
}

func rollbackFixtures() (*appsv1.Deployment, *appsv1.ReplicaSet) {
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: rollbackTestNamespace, Name: rollbackTestName, UID: "deployment-uid", ResourceVersion: "10", Generation: 10,
			Annotations: map[string]string{
				"deployment.kubernetes.io/revision":         "7",
				"reliability.kubeoperator.io/rollout-owner": "manual",
			},
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To[int32](1), Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "backend"}},
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RollingUpdateDeploymentStrategyType,
				RollingUpdate: &appsv1.RollingUpdateDeployment{
					MaxUnavailable: ptr.To(intstr.FromString("25%")), MaxSurge: ptr.To(intstr.FromString("25%")),
				},
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: map[string]string{"app": "backend"}, Annotations: map[string]string{"team": "example"}},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "backend", Image: "example.invalid/backend:2"}}},
			},
		},
		Status: appsv1.DeploymentStatus{ObservedGeneration: 10, Replicas: 1, ReadyReplicas: 1, AvailableReplicas: 1},
	}
	history := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: deployment.Namespace, Name: "backend-older", UID: "history-uid", ResourceVersion: "11",
			Annotations:     map[string]string{"deployment.kubernetes.io/revision": "6"},
			OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(deployment, appsv1.SchemeGroupVersion.WithKind("Deployment"))},
		},
		Spec: appsv1.ReplicaSetSpec{
			Replicas: ptr.To[int32](0), Selector: deployment.Spec.Selector.DeepCopy(), Template: *deployment.Spec.Template.DeepCopy(),
		},
	}
	history.Spec.Selector.MatchLabels["pod-template-hash"] = "older"
	history.Spec.Template.Labels["pod-template-hash"] = "older"
	history.Spec.Template.Spec.Containers[0].Image = "example.invalid/backend:1"
	return deployment, history
}

func rollbackTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return scheme
}

func rollbackIntent(t *testing.T, history *appsv1.ReplicaSet) api.RollbackIntent {
	t.Helper()
	digest, err := RollbackTemplateDigest(history.Spec.Template)
	if err != nil {
		t.Fatal(err)
	}
	return api.RollbackIntent{ReplicaSetName: history.Name, ReplicaSetUID: history.UID, Revision: 6, TemplateDigest: digest}
}

type rollbackReaderWithError struct {
	client.Reader
	err error
}

func (r rollbackReaderWithError) Get(_ context.Context, _ client.ObjectKey, _ client.Object, _ ...client.GetOption) error {
	return r.err
}
