package prometheus

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

func TestTrafficRulesRequirePairedUIDScopedIntegers(t *testing.T) {
	for _, tc := range []struct {
		name string
		edit func([]fixtureSeries)
		want int
	}{
		{name: "complete", want: 3},
		{name: "stale identity", edit: func(series []fixtureSeries) { series[1].Metric["deployment_uid"] = "previous-uid" }},
		{name: "estimated counts", edit: func(series []fixtureSeries) { series[0].Values[0][1] = "100.5" }},
		{name: "mismatched timestamps", edit: func(series []fixtureSeries) { series[1].Values[0][0] = int64(1700000036) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if err := r.ParseForm(); err != nil {
					t.Error(err)
				}
				want := `{__name__=~"kubeoperator:sli_requests:count30s|kubeoperator:sli_errors:count30s",namespace="payments",deployment="checkout",deployment_uid="uid"}[120001ms]`
				if got := r.Form.Get("query"); got != want {
					t.Errorf("selector = %q, want %q", got, want)
				}
				rows := []fixtureSeries{newFixtureSeries(requestsMetric, "100", "200", "300"), newFixtureSeries(errorsMetric, "1", "2", "3")}
				if tc.edit != nil {
					tc.edit(rows)
				}
				writeMatrix(t, w, rows)
			}))
			defer server.Close()
			source, err := New(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			target := observation.Ref{Namespace: "payments", Name: "checkout", UID: "uid"}
			got, err := source.Traffic(t.Context(), target, firstBoundary, firstBoundary.Add(2*time.Minute))
			if err != nil || len(got) != tc.want {
				t.Fatalf("samples %+v, error %v, wanted %d samples", got, err, tc.want)
			}
			if tc.want > 0 && (got[0].Requests != 100 || got[2].Errors != 3) {
				t.Fatalf("bad workload samples: %+v", got)
			}
		})
	}
}

func TestCapacityRulesScopeThePVCIdentity(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		if query := r.Form.Get("query"); !strings.Contains(query, `namespace="payments",persistentvolumeclaim="data",persistentvolumeclaim_uid="claim-a"`) {
			t.Errorf("wrong capacity selector: %s", query)
		}
		row := func(name, value string) fixtureSeries {
			return fixtureSeries{
				Metric: map[string]string{"__name__": name, "namespace": "payments", "persistentvolumeclaim": "data", "persistentvolumeclaim_uid": "claim-a"},
				Values: [][]any{{firstBoundary.Unix(), value}},
			}
		}
		writeMatrix(t, w, []fixtureSeries{row(capacityBytesMetric, "2048"), row(availableBytesMetric, "512")})
	}))
	defer server.Close()
	source, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ref := observation.Ref{Namespace: "payments", Name: "data", UID: "claim-a"}
	points, err := source.Capacity(t.Context(), ref, firstBoundary.Add(-time.Minute), firstBoundary)
	if err != nil || len(points) != 1 || points[0].Available != 512 || points[0].Capacity != 2048 {
		t.Fatalf("wrong PVC samples %+v, %v", points, err)
	}
}
