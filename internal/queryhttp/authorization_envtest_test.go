package queryhttp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	wire "github.com/rainyZhou2/KubeOperator/api/query/v1"
	"github.com/rainyZhou2/KubeOperator/internal/query"
	"github.com/rainyZhou2/KubeOperator/internal/queryhttp"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestEnvironmentQueryDelegatesRBACAndPagination(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run Kubernetes integration")
	}

	const allowed = "query-test-token"
	const denied = "query-denied-token"
	tokens := filepath.Join(t.TempDir(), "tokens.csv")
	if err := os.WriteFile(tokens, []byte(allowed+",query-allowed,allowed-id\n"+denied+",query-denied,denied-id\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	env := &envtest.Environment{
		UseExistingCluster: ptr.To(false), BinaryAssetsDirectory: assets,
		ControlPlaneStartTimeout: 30 * time.Second, ControlPlaneStopTimeout: 15 * time.Second,
	}
	server := env.ControlPlane.GetAPIServer().Configure()
	server.Set("authorization-mode", "RBAC")
	server.Set("token-auth-file", tokens)
	config, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	admin, err := kubernetes.NewForConfig(config)
	if err != nil {
		t.Fatal(err)
	}
	for _, ns := range []string{"workloads", "outside"} {
		if _, err := admin.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		deploymentReaderRole(t, ctx, admin, ns)
	}
	for _, name := range []string{"backend-a", "backend-b"} {
		labels := map[string]string{"app": name}
		item := &appsv1.Deployment{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: appsv1.DeploymentSpec{Selector: &metav1.LabelSelector{MatchLabels: labels},
				Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels},
					Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "fixture.invalid/backend:1"}}}}},
		}
		if _, err := admin.AppsV1().Deployments("workloads").Create(ctx, item, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}

	reader, err := query.NewKubernetesReader(config)
	if err != nil {
		t.Fatal(err)
	}
	h := queryhttp.New(query.New("cluster-a", "workloads", reader))
	for _, tc := range []struct {
		method, path, token, payload string
		code                         int
	}{
		{"GET", "/v1/resources?namespace=workloads", "unknown-token", "", http.StatusUnauthorized},
		{"GET", "/v1/resources?namespace=workloads", denied, "", http.StatusForbidden},
		{"GET", "/v1/resources?namespace=outside", allowed, "", http.StatusForbidden},
		{"GET", "/v1/resources/nonexistent?namespace=workloads", allowed, "", http.StatusNotFound},
		{"GET", "/v1/resources?namespace=workloads&cursor=bad", allowed, "", http.StatusBadRequest},
		{"POST", "/v1/topology/query", allowed, `{"namespace":"workloads"}`, http.StatusForbidden},
	} {
		out := request(h, tc.method, tc.path, "Bearer "+tc.token, tc.payload)
		if out.Code != tc.code {
			t.Fatalf("%s %s: status %d, want %d, body %s", tc.method, tc.path, out.Code, tc.code, out.Body)
		}
	}
	first := request(h, "GET", "/v1/resources?namespace=workloads&limit=1", "Bearer "+allowed, "")
	var firstPage wire.Page[wire.Deployment]
	if err := json.Unmarshal(first.Body.Bytes(), &firstPage); first.Code != 200 || err != nil ||
		len(firstPage.Items) != 1 || firstPage.NextCursor == "" || firstPage.ResourceVersion == "" {
		t.Fatalf("first page: %d %s, decode %v", first.Code, first.Body, err)
	}
	path := "/v1/resources?namespace=workloads&limit=1&cursor=" + url.QueryEscape(firstPage.NextCursor)
	wrongCollection := "/v1/incidents?namespace=workloads&limit=1&cursor=" + url.QueryEscape(firstPage.NextCursor)
	if out := request(h, "GET", wrongCollection, "Bearer "+allowed, ""); out.Code != http.StatusBadRequest {
		t.Fatalf("cross-collection cursor: %d %s", out.Code, out.Body)
	}
	second := request(h, "GET", path, "Bearer "+allowed, "")
	var secondPage wire.Page[wire.Deployment]
	if err := json.Unmarshal(second.Body.Bytes(), &secondPage); second.Code != 200 || err != nil || len(secondPage.Items) != 1 ||
		secondPage.ResourceVersion != firstPage.ResourceVersion || firstPage.Items[0].Target.UID == secondPage.Items[0].Target.UID ||
		secondPage.NextCursor != "" {
		t.Fatalf("second page: %d %s, decode %v", second.Code, second.Body, err)
	}

	if err := admin.RbacV1().RoleBindings("workloads").Delete(ctx, "query-test-reader", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		if out := request(h, "GET", "/v1/resources?namespace=workloads", "Bearer "+allowed, ""); out.Code == http.StatusForbidden {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("query access did not expire after RBAC removal")
		case <-ticker.C:
		}
	}
}

func deploymentReaderRole(t *testing.T, ctx context.Context, admin kubernetes.Interface, namespace string) {
	t.Helper()
	const name = "query-test-reader"
	role := &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Rules:      []rbacv1.PolicyRule{{APIGroups: []string{"apps"}, Resources: []string{"deployments"}, Verbs: []string{"get", "list"}}},
	}
	if _, err := admin.RbacV1().Roles(namespace).Create(ctx, role, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	binding := &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Subjects:   []rbacv1.Subject{{APIGroup: rbacv1.GroupName, Kind: "User", Name: "query-allowed"}},
		RoleRef:    rbacv1.RoleRef{APIGroup: rbacv1.GroupName, Kind: "Role", Name: name},
	}
	if _, err := admin.RbacV1().RoleBindings(namespace).Create(ctx, binding, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}
