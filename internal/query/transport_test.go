package query

import (
	"net/http"
	"strings"
	"testing"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func TestBearerTransportUsesOnlyPinnedHTTPSReads(t *testing.T) {
	var calls int
	transport := bearerTransport{host: "kube.example:443", base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls++
		if got := req.Header.Get("Authorization"); got != "Bearer caller-token" {
			t.Errorf("upstream authorization = %q", got)
		}
		return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody}, nil
	})}
	for _, tc := range []struct {
		method, address string
		token           string
		allowed         bool
	}{
		{"GET", "https://kube.example:443/apis/apps/v1/namespaces/workloads/deployments", "caller-token", true},
		{"POST", "https://kube.example:443/api/v1", "caller-token", false},
		{"GET", "http://kube.example:443/api/v1", "caller-token", false},
		{"GET", "https://outside.example:443/api/v1", "caller-token", false},
		{"GET", "https://kube.example:443/api/v1", "", false},
	} {
		request, err := http.NewRequestWithContext(WithBearer(t.Context(), tc.token), tc.method, tc.address, strings.NewReader(""))
		if err != nil {
			t.Fatal(err)
		}
		request.Header.Set("Authorization", "Bearer unused-token")
		response, err := transport.RoundTrip(request)
		if tc.allowed {
			if err != nil {
				t.Fatal(err)
			}
			response.Body.Close()
		} else if err == nil {
			t.Fatalf("unexpected forwarding: %s %s", tc.method, tc.address)
		}
		if got := request.Header.Get("Authorization"); got != "Bearer unused-token" {
			t.Fatalf("mutated original request authorization: %q", got)
		}
	}
	if calls != 1 {
		t.Fatalf("upstream calls = %d, want 1", calls)
	}
}
