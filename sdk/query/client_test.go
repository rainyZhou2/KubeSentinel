package query_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	v1 "github.com/rainyZhou2/KubeOperator/api/query/v1"
	"github.com/rainyZhou2/KubeOperator/sdk/query"
)

func TestOperationsUseReadOnlyContract(t *testing.T) {
	tests := []struct {
		method, path, params, body string
		invoke                     func(context.Context, *query.Client) (any, error)
		response, wantJSON         string
	}{
		{http.MethodGet, "/v1/capabilities", "", "", func(ctx context.Context, c *query.Client) (any, error) { return c.Capabilities(ctx) }, `{"apiVersion":"v1"}`, `"apiVersion":"v1"`},
		{http.MethodGet, "/v1/openapi.json", "", "", func(ctx context.Context, c *query.Client) (any, error) { return c.OpenAPI(ctx) }, `{"openapi":"3.0.3"}`, `"openapi":"3.0.3"`},
		{http.MethodGet, "/v1/resources", "cursor=a%2B%2F%3D&limit=5&namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) {
			return c.ListResources(ctx, "prod", query.PageOptions{Limit: 5, Cursor: "a+/="})
		}, `{"items":[],"nextCursor":"next","resourceVersion":"10"}`, `"nextCursor":"next"`},
		{http.MethodGet, "/v1/resources/my-app.v2", "namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) {
			return c.GetResource(ctx, "prod", "my-app.v2")
		}, `{"desiredReplicas":2}`, `"desiredReplicas":2`},
		{http.MethodPost, "/v1/topology/query", "", `{"namespace":"prod"}`, func(ctx context.Context, c *query.Client) (any, error) {
			return c.QueryTopology(ctx, v1.TopologyRequest{Namespace: "prod"})
		}, `{"namespace":"prod"}`, `"namespace":"prod"`},
		{http.MethodGet, "/v1/incidents", "namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) {
			return c.ListIncidents(ctx, "prod", query.PageOptions{})
		}, `{"items":[{"id":"incident-a"}]}`, `"id":"incident-a"`},
		{http.MethodGet, "/v1/incidents/incident-a", "namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) {
			return c.GetIncident(ctx, "prod", "incident-a")
		}, `{"id":"incident-a"}`, `"id":"incident-a"`},
		{http.MethodPost, "/v1/rca/analyze", "", `{"namespace":"prod","incidentId":"incident-a"}`, func(ctx context.Context, c *query.Client) (any, error) {
			return c.Analyze(ctx, v1.AnalysisRequest{Namespace: "prod", IncidentID: "incident-a"})
		}, `{"incidentId":"incident-a"}`, `"incidentId":"incident-a"`},
		{http.MethodGet, "/v1/events", "namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) {
			return c.ListEvents(ctx, "prod", query.PageOptions{})
		}, `{"items":[{"id":"event-a"}]}`, `"id":"event-a"`},
		{http.MethodGet, "/v1/actions/action-a", "namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) { return c.GetAction(ctx, "prod", "action-a") }, `{"id":"action-a"}`, `"id":"action-a"`},
		{http.MethodGet, "/v1/report", "namespace=prod", "", func(ctx context.Context, c *query.Client) (any, error) { return c.Report(ctx, "prod") }, `{"clusterId":"west"}`, `"clusterId":"west"`},
	}
	for _, test := range tests {
		t.Run(test.path, func(t *testing.T) {
			public := test.path == "/v1/capabilities" || test.path == "/v1/openapi.json"
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != test.method || r.URL.EscapedPath() != test.path || r.URL.RawQuery != test.params {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.RequestURI())
				}
				if got := r.Header.Get("Authorization"); (public && got != "") || (!public && got != "Bearer test-token") {
					t.Error("unexpected authorization header")
				}
				if body, err := io.ReadAll(r.Body); err != nil || string(body) != test.body {
					t.Errorf("unexpected request body %q, error %v", body, err)
				}
				if test.method == http.MethodPost && r.Header.Get("Content-Type") != "application/json" {
					t.Error("POST must advertise JSON")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, test.response)
			}))
			defer server.Close()

			client, err := query.NewClient(server.URL, server.Client(), func(context.Context) (string, error) {
				if public {
					t.Error("public discovery requested a token")
				}
				return "test-token", nil
			})
			if err != nil {
				t.Fatal(err)
			}
			result, err := test.invoke(context.Background(), client)
			if err != nil {
				t.Fatal(err)
			}
			encoded, err := json.Marshal(result)
			if err != nil || !strings.Contains(string(encoded), test.wantJSON) {
				t.Fatalf("unexpected decoded result %s, error %v", encoded, err)
			}
		})
	}
}

func TestClientRejectsRedirectBeforeForwardingToken(t *testing.T) {
	var redirected atomic.Bool
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/redirect-target" {
			redirected.Store(true)
			http.Error(w, "redirect followed", http.StatusBadRequest)
			return
		}
		if r.Header.Get("Authorization") != "Bearer test-token" {
			t.Error("query did not send its bearer token")
		}
		http.Redirect(w, r, "/redirect-target", http.StatusTemporaryRedirect)
	}))
	defer server.Close()
	client := dataClient(t, server, "test-token")
	if _, err := client.Report(context.Background(), "prod"); !errors.Is(err, query.ErrRedirect) {
		t.Fatalf("expected redirect rejection, got %v", err)
	}
	if redirected.Load() {
		t.Fatal("SDK made another request after a redirect")
	}
}

func TestClientGetsCurrentKubernetesTokenForEachQuery(t *testing.T) {
	tokens := []string{"opaque:credential@one", "opaque:credential@two"}
	var received atomic.Int32
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index := received.Add(1) - 1
		if index >= int32(len(tokens)) || r.Header.Get("Authorization") != "Bearer "+tokens[index] {
			t.Error("query did not use the current Kubernetes token")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"namespace":"prod"}`)
	}))
	defer server.Close()
	provided := 0
	client, err := query.NewClient(server.URL, server.Client(), func(context.Context) (string, error) {
		token := tokens[provided]
		provided++
		return token, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for range tokens {
		if _, err := client.Report(context.Background(), "prod"); err != nil {
			t.Fatal(err)
		}
	}
}

func TestClientRejectsInvalidInputBeforeSendingRequest(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("SDK sent a request with invalid input")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer server.Close()
	ctx := context.Background()
	client := dataClient(t, server, "test-token")
	for _, endpoint := range []string{"http://localhost", "https:///v1", "https://name:password@localhost", "https://localhost?x=y", "https://localhost#fragment", "https://localhost/v1"} {
		if _, err := query.NewClient(endpoint, server.Client(), nil); err == nil {
			t.Errorf("accepted invalid origin %q", endpoint)
		}
	}
	if _, err := query.NewClient(server.URL, nil, nil); err == nil {
		t.Error("accepted a missing HTTP client")
	}
	for _, opts := range []query.PageOptions{{Limit: -1}, {Limit: 101}, {Cursor: strings.Repeat("a", 4097)}} {
		if _, err := client.ListResources(ctx, "prod", opts); err == nil {
			t.Error("accepted invalid pagination")
		}
	}
	if _, err := client.Report(ctx, ""); err == nil {
		t.Error("accepted an empty namespace")
	}
	if _, err := client.GetAction(ctx, "prod", "../report"); err == nil {
		t.Error("accepted a route traversal")
	}
	if _, err := dataClient(t, server, "x\r\nx-header: injected").Report(ctx, "prod"); err == nil {
		t.Error("accepted a malformed bearer token")
	}
	if _, err := dataClient(t, server, strings.Repeat("a", 8193)).Report(ctx, "prod"); err == nil {
		t.Error("accepted a bearer token exceeding the service limit")
	}
	public, err := query.NewClient(server.URL, server.Client(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := public.Report(ctx, "prod"); err == nil {
		t.Error("sent a data query without a token provider")
	}
}

func TestClientBoundsResponsesAndDecodesAPIError(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/v1/topology/query" {
			writeLargeJSON(w, 9)
			return
		}
		switch r.URL.Query().Get("namespace") {
		case "big":
			writeLargeJSON(w, 17)
		case "expired":
			w.WriteHeader(http.StatusGone)
			_, _ = io.WriteString(w, `{"code":"cursor_expired","message":"start from the first page","requestId":"example","retryable":false}`)
		case "bad-json":
			_, _ = io.WriteString(w, `null`)
		case "proxy":
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `unexpected proxy response`)
		}
	}))
	defer server.Close()
	client := dataClient(t, server, "test-token")
	ctx := context.Background()
	if topology, err := client.QueryTopology(ctx, v1.TopologyRequest{Namespace: "prod"}); err != nil || topology.Namespace != "prod" {
		t.Fatalf("topology within size limit rejected with %v", err)
	}
	if _, err := client.Report(ctx, "big"); !errors.Is(err, query.ErrResponseTooLarge) {
		t.Fatalf("expected bounded response error, got %v", err)
	}
	if _, err := client.Report(ctx, "bad-json"); err == nil {
		t.Fatal("accepted a non-object success response")
	}
	_, err := client.ListEvents(ctx, "expired", query.PageOptions{Cursor: "opaque"})
	var apiErr *query.APIError
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusGone || apiErr.Details.Code != "cursor_expired" || apiErr.Details.RequestID != "example" {
		t.Fatalf("expected a cursor error with HTTP and API details, got %v", err)
	}
	_, err = client.Report(ctx, "proxy")
	if !errors.As(err, &apiErr) || apiErr.StatusCode != http.StatusBadGateway || strings.Contains(err.Error(), "unexpected proxy response") {
		t.Fatalf("expected a bounded status error for invalid error payload, got %v", err)
	}
}

func writeLargeJSON(w http.ResponseWriter, megabytes int) {
	_, _ = io.WriteString(w, `{"namespace":"prod","padding":"`)
	chunk := strings.Repeat("a", 1<<20)
	for range megabytes {
		if _, err := io.WriteString(w, chunk); err != nil {
			return
		}
	}
	_, _ = io.WriteString(w, `"}`)
}

func dataClient(t *testing.T, server *httptest.Server, token string) *query.Client {
	t.Helper()
	client, err := query.NewClient(server.URL, server.Client(), func(context.Context) (string, error) { return token, nil })
	if err != nil {
		t.Fatal(err)
	}
	return client
}
