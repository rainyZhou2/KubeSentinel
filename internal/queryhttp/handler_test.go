package queryhttp_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	wire "github.com/rainyZhou2/KubeOperator/api/query/v1"
	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/query"
	"github.com/rainyZhou2/KubeOperator/internal/queryhttp"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func fixture(t *testing.T, objects ...client.Object) http.Handler {
	t.Helper()
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{appsv1.AddToScheme, api.AddToScheme, api.AddActionToScheme, api.AddEventToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build()
	return queryhttp.New(query.New("cluster-a", "workloads", reader))
}

func request(h http.Handler, method, path, token, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", token)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)
	return out
}

func TestQueryHTTPEnforcesScopeAndProjectsWorkload(t *testing.T) {
	handler := fixture(t, &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "backend", Namespace: "workloads", UID: "dep-a",
			Annotations: map[string]string{"test.local/private": "private_value"}},
		Spec: appsv1.DeploymentSpec{Replicas: ptr.To(int32(2))},
	})
	for _, tc := range []struct {
		name, method, path, token, body string
		status                          int
		code                            string
	}{
		{"public capabilities", "GET", "/v1/capabilities", "", "", 200, ""},
		{"missing bearer", "GET", "/v1/resources?namespace=workloads", "", "", 401, "unauthorized"},
		{"foreign namespace", "GET", "/v1/resources?namespace=outside", "Bearer caller", "", 403, "forbidden"},
		{"duplicate namespace", "GET", "/v1/resources?namespace=workloads&namespace=outside", "Bearer caller", "", 400, "invalid_request"},
		{"unbounded page", "GET", "/v1/resources?namespace=workloads&limit=101", "Bearer caller", "", 400, "invalid_request"},
		{"reject write", "DELETE", "/v1/resources/backend?namespace=workloads", "Bearer caller", "", 405, "method_not_allowed"},
		{"no cluster query field", "POST", "/v1/topology/query", "Bearer caller", `{"namespace":"workloads","clusterReferences":true}`, 400, "invalid_request"},
		{"namespace cannot be null", "POST", "/v1/topology/query", "Bearer caller", `{"namespace":null}`, 400, "invalid_request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := request(handler, tc.method, tc.path, tc.token, tc.body)
			if out.Code != tc.status {
				t.Fatalf("status = %d, body = %s", out.Code, out.Body)
			}
			if tc.code != "" {
				var e wire.Error
				if err := json.Unmarshal(out.Body.Bytes(), &e); err != nil || e.Code != tc.code || e.RequestID == "" ||
					e.RequestID != out.Header().Get("X-Request-ID") {
					t.Fatalf("error = %+v, decode = %v", e, err)
				}
			}
		})
	}
	out := request(handler, "GET", "/v1/resources/backend?namespace=workloads", "Bearer caller", "")
	var deployment wire.Deployment
	if err := json.Unmarshal(out.Body.Bytes(), &deployment); out.Code != 200 || err != nil || deployment.Target.UID != "dep-a" ||
		deployment.DesiredReplicas != 2 || strings.Contains(out.Body.String(), "private_value") {
		t.Fatalf("deployment response = %d %s, decode = %v", out.Code, out.Body, err)
	}
}

func TestQueryHTTPRejectsCrossTenantRecordAndOmitsActionAudit(t *testing.T) {
	handler := fixture(t, &api.Incident{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "foreign"},
		Spec:       api.IncidentSpec{Target: api.TargetRef{Tenant: "outside", Namespace: "workloads", ClusterID: "cluster-a"}},
	}, &api.ActionRequest{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "act"},
		Spec:       api.ActionRequestSpec{ClusterID: "cluster-a", TargetName: "backend", TargetUID: "dep-a", IdempotencyKey: "secret-intent"},
		Status:     api.ActionRequestStatus{Phase: "Unknown", Resolution: &api.ActionResolutionRecord{AuditReference: "private-ticket"}},
	})
	foreign := request(handler, "GET", "/v1/incidents/foreign?namespace=workloads", "Bearer caller", "")
	if foreign.Code != 404 {
		t.Fatalf("cross-tenant result: %d %s", foreign.Code, foreign.Body)
	}
	out := request(handler, "GET", "/v1/actions/act?namespace=workloads", "Bearer caller", "")
	if out.Code != 200 || !strings.Contains(out.Body.String(), `"resolved":true`) ||
		strings.Contains(out.Body.String(), "private-ticket") || strings.Contains(out.Body.String(), "secret-intent") {
		t.Fatalf("action response: %d %s", out.Code, out.Body)
	}
}
