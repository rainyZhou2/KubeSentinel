package main

import (
	"net/http"
	"net/http/httptest"
	"testing"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestReadinessAllowsAStandbyWithWorkingAPI(t *testing.T) {
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{api.AddToScheme, appsv1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	lease := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: "prod"}}
	available := fake.NewClientBuilder().WithScheme(scheme).WithObjects(lease).Build()
	if err := readiness(available, "prod", true)(request); err != nil {
		t.Fatalf("standby readiness failed: %v", err)
	}
	if err := readiness(available, "other", true)(request); err == nil {
		t.Fatal("ready without the Lease in the watched namespace")
	}
}
