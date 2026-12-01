package kubernetes

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/rainyZhou2/KubeOperator/internal/action"
	appsv1 "k8s.io/api/apps/v1"
	autoscalingv1 "k8s.io/api/autoscaling/v1"
	autoscalingv2 "k8s.io/api/autoscaling/v2"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientset "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestScaleWriteDoesNotRetryAfterAmbiguousResponse(t *testing.T) {
	for _, dryRun := range []bool{false, true} {
		name := "live"
		if dryRun {
			name = "dry-run"
		}
		t.Run(name, func(t *testing.T) {
			calls := 0
			transport := scaleTransport(func(request *http.Request) (*http.Response, error) {
				calls++
				if request.Method != http.MethodPut || request.URL.Path != "/apis/apps/v1/namespaces/workloads/deployments/backend/scale" {
					t.Fatalf("unexpected request %s %s", request.Method, request.URL.Path)
				}
				if got := request.URL.Query().Get("dryRun"); (got == "All") != dryRun {
					t.Fatalf("unexpected dryRun parameter %q", got)
				}
				var body autoscalingv1.Scale
				if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
					t.Fatal(err)
				}
				if body.Namespace != "workloads" || body.Name != "backend" || body.UID != "target-uid" || body.ResourceVersion != "123" || body.Spec.Replicas != 4 {
					t.Fatalf("write omitted target identity, version or replicas: %+v", body)
				}
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Header:     http.Header{"Content-Type": {"application/json"}, "Retry-After": {"0"}},
					Body:       io.NopCloser(strings.NewReader(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"ServiceUnavailable","code":503}`)),
					Request:    request,
				}, nil
			})
			kube, err := clientset.NewForConfigAndClient(&rest.Config{Host: "https://kubernetes.invalid"}, &http.Client{Transport: transport})
			if err != nil {
				t.Fatal(err)
			}
			adapter := NewScaleTarget(kube, nil)
			target := action.Target{UID: "target-uid", ResourceVersion: "123", Replicas: 2}
			if err := adapter.Update(t.Context(), "workloads", "backend", target, 4, dryRun); !apierrors.IsServiceUnavailable(err) {
				t.Fatalf("expected original API error, got %v", err)
			}
			if calls != 1 {
				t.Fatalf("expected one scale submission, got %d", calls)
			}
		})
	}
}

func TestScaleInspectionRequiresCompleteAutoscalerInventory(t *testing.T) {
	const response = `{"kind":"Scale","apiVersion":"autoscaling/v1","metadata":{"uid":"target-uid","resourceVersion":"123"},"spec":{"replicas":2}}`
	transport := scaleTransport(func(request *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"application/json"}},
			Body:       io.NopCloser(strings.NewReader(response)),
			Request:    request,
		}, nil
	})
	kube, err := clientset.NewForConfigAndClient(&rest.Config{Host: "https://kubernetes.invalid"}, &http.Client{Transport: transport})
	if err != nil {
		t.Fatal(err)
	}
	reader := &scaleReader{
		deployment: appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{UID: "target-uid", ResourceVersion: "123", Annotations: map[string]string{scaleOwnerAnnotation: "manual"}}},
		hpa:        autoscalingv2.HorizontalPodAutoscaler{Spec: autoscalingv2.HorizontalPodAutoscalerSpec{ScaleTargetRef: autoscalingv2.CrossVersionObjectReference{APIVersion: "apps/v1", Kind: "Deployment", Name: "backend"}}},
	}
	adapter := NewScaleTarget(kube, reader)
	target, err := adapter.Inspect(t.Context(), "workloads", "backend")
	if err != nil || !target.Autoscaled || target.ScaleOwner != "manual" {
		t.Fatalf("inspection missed live ownership: %+v, %v", target, err)
	}
	reader.incomplete = true
	reader.pages = 0
	if _, err := adapter.Inspect(t.Context(), "workloads", "backend"); err == nil {
		t.Fatal("inspection accepted incomplete HPA visibility")
	}
	if reader.pages != scaleInspectionPages {
		t.Fatalf("expected at most %d HPA pages, got %d", scaleInspectionPages, reader.pages)
	}
	target, err = adapter.Observe(t.Context(), "workloads", "backend")
	if err != nil || target.UID != "target-uid" || target.ResourceVersion != "123" || target.Replicas != 2 {
		t.Fatalf("recovery observation depended on HPA visibility: %+v, %v", target, err)
	}
}

type scaleReader struct {
	deployment appsv1.Deployment
	hpa        autoscalingv2.HorizontalPodAutoscaler
	pages      int
	incomplete bool
}

func (r *scaleReader) Get(_ context.Context, _ client.ObjectKey, output client.Object, _ ...client.GetOption) error {
	r.deployment.DeepCopyInto(output.(*appsv1.Deployment))
	return nil
}

func (r *scaleReader) List(_ context.Context, output client.ObjectList, _ ...client.ListOption) error {
	r.pages++
	list := output.(*autoscalingv2.HorizontalPodAutoscalerList)
	list.ResourceVersion = "456"
	if r.incomplete {
		list.Continue = "next"
	} else {
		list.Items = []autoscalingv2.HorizontalPodAutoscaler{r.hpa}
	}
	return nil
}

type scaleTransport func(*http.Request) (*http.Response, error)

func (transport scaleTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	return transport(request)
}
