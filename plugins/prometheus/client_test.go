package prometheus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var firstBoundary = time.Unix(1700000000, 0).UTC()

func TestObserveUsesStoredPhaseAndWorstSegment(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/monitoring/api/v1/query" {
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
		}
		if err := r.ParseForm(); err != nil {
			t.Error(err)
		}
		wantQuery := `{__name__=~"kubeoperator:sli_requests:count30s|kubeoperator:sli_errors:count30s|kubeoperator:sli_p95:milliseconds30s",namespace="payments",deployment="checkout",deployment_uid="uid\"\n\\checked"}[90001ms]`
		if got := r.Form.Get("query"); got != wantQuery {
			t.Errorf("wrong fixed selector\ngot  %q\nwant %q", got, wantQuery)
		}
		if got := r.Form.Get("time"); got != "2023-11-14T22:15:20Z" || r.Form.Get("timeout") == "" {
			t.Errorf("wrong evaluation parameters %v", r.Form)
		}
		response := completeMatrix()
		for i := range response {
			response[i].Metric["deployment_uid"] = "uid\"\n\\checked"
		}
		writeMatrix(t, w, response)
	}))
	defer server.Close()

	client, err := New(server.URL + "/monitoring/")
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.Observe(context.Background(), "payments", "checkout", "uid\"\n\\checked", firstBoundary, firstBoundary.Add(120*time.Second))
	if err != nil || got == nil {
		t.Fatalf("expected complete evidence, got %v, %v", got, err)
	}
	if !got.Start.Time.Equal(firstBoundary.Add(5*time.Second)) || !got.End.Time.Equal(firstBoundary.Add(95*time.Second)) ||
		got.Requests != 452 || got.ErrorRateBPS != 198 || got.P95Millis != 80 {
		t.Fatalf("wrong window evidence: %+v", got)
	}
}

func TestObserveRejectsIncompleteOrUnreliableEvidence(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func([]fixtureSeries) []fixtureSeries
	}{
		{"empty matrix", func(series []fixtureSeries) []fixtureSeries { return nil }},
		{"missing metric", func(series []fixtureSeries) []fixtureSeries { return series[:2] }},
		{"duplicate metric", func(series []fixtureSeries) []fixtureSeries { return append(series, series[0]) }},
		{"unaggregated series", func(series []fixtureSeries) []fixtureSeries {
			series[1].Metric["instance"] = "partial"
			return series
		}},
		{"different identity", func(series []fixtureSeries) []fixtureSeries {
			series[0].Metric["deployment_uid"] = "old-uid"
			return series
		}},
		{"missing last segment", func(series []fixtureSeries) []fixtureSeries {
			for i := range series {
				series[i].Values = series[i].Values[:2]
			}
			return series
		}},
		{"missing first segment", func(series []fixtureSeries) []fixtureSeries {
			for i := range series {
				series[i].Values = series[i].Values[1:]
			}
			return series
		}},
		{"gap", func(series []fixtureSeries) []fixtureSeries {
			for i := range series {
				series[i].Values = append(series[i].Values[:1], series[i].Values[2])
			}
			return series
		}},
		{"overlap at start", func(series []fixtureSeries) []fixtureSeries {
			for i := range series {
				series[i].Values[0][0] = int64(1700000029)
			}
			return series
		}},
		{"shifted metric", func(series []fixtureSeries) []fixtureSeries {
			series[2].Values[1][0] = int64(1700000066)
			return series
		}},
		{"submillisecond timestamp", func(series []fixtureSeries) []fixtureSeries {
			series[2].Values[1][0] = json.Number("1700000065.0001")
			return series
		}},
		{"no traffic", changeSample(0, "0")},
		{"subrequest estimate", changeSample(0, "0.3")},
		{"negative errors", changeSample(1, "-1")},
		{"errors exceed requests", changeSample(1, "102")},
		{"nonfinite latency", changeSample(2, "+Inf")},
		{"nonfinite count", changeSample(0, "NaN")},
		{"out of bounds latency", changeSample(2, "2147483647.1")},
		{"native histogram", func(series []fixtureSeries) []fixtureSeries {
			series[2].Histograms = [][]any{{int64(1700000065), map[string]string{"count": "101.1", "sum": "8"}}}
			return series
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				writeMatrix(t, w, tc.mutate(completeMatrix()))
			}))
			defer server.Close()
			client, err := New(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			got, err := client.Observe(context.Background(), "payments", "checkout", "uid", firstBoundary, firstBoundary.Add(120*time.Second))
			if err != nil || got != nil {
				t.Fatalf("expected unavailable evidence, got %v, %v", got, err)
			}
		})
	}
}

func TestObserveReturnsErrorsForProtocolFailures(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		statusCode int
	}{
		{"unavailable", `unavailable`, http.StatusServiceUnavailable},
		{"redirect", `redirect`, http.StatusFound},
		{"API error", `{"status":"error","error":"private details"}`, http.StatusOK},
		{"wrong result type", `{"status":"success","data":{"resultType":"vector","result":[]}}`, http.StatusOK},
		{"trailing data", `{"status":"success","data":{"resultType":"matrix","result":[]}}{}`, http.StatusOK},
		{"oversize", strings.Repeat(" ", 300<<10), http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v1/query" {
					t.Errorf("followed redirect to %s", r.URL.Path)
				}
				w.Header().Set("Location", "/redirected")
				w.WriteHeader(tc.statusCode)
				_, _ = fmt.Fprint(w, tc.body)
			}))
			defer server.Close()
			client, err := New(server.URL)
			if err != nil {
				t.Fatal(err)
			}
			got, err := client.Observe(context.Background(), "payments", "checkout", "uid", firstBoundary, firstBoundary.Add(120*time.Second))
			if err == nil || got != nil || strings.Contains(err.Error(), "private details") {
				t.Fatalf("expected sanitized protocol error, got %v, %v", got, err)
			}
		})
	}
}

func TestObserveTreatsPrometheusWarningsAsUnavailableData(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := json.NewEncoder(w).Encode(map[string]any{
			"status": "success", "warnings": []string{"partial data"},
			"data": map[string]any{"resultType": "matrix", "result": completeMatrix()},
		}); err != nil {
			t.Error(err)
		}
	}))
	defer server.Close()
	client, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	got, err := client.Observe(context.Background(), "payments", "checkout", "uid", firstBoundary, firstBoundary.Add(120*time.Second))
	if err != nil || got != nil {
		t.Fatalf("expected unavailable evidence, got %v, %v", got, err)
	}
}

func TestNewRejectsUnusableEndpoints(t *testing.T) {
	for _, endpoint := range []string{"", "/relative", "file:///tmp/prometheus", "https://user:credential@example.test", "https://example.test?token=secret", "https://example.test/#fragment", "https://example.test/prometheus%2Fother"} {
		if client, err := New(endpoint); err == nil || client != nil {
			t.Errorf("accepted unusable endpoint %q", endpoint)
		}
	}
}

func TestObserveHonorsContextCancellation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("attempted query after context cancellation")
		writeMatrix(t, w, completeMatrix())
	}))
	defer server.Close()
	client, err := New(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := client.Observe(ctx, "payments", "checkout", "uid", firstBoundary, firstBoundary.Add(120*time.Second))
	if !errors.Is(err, context.Canceled) || got != nil {
		t.Fatalf("expected cancellation, got %v, %v", got, err)
	}
}

type fixtureSeries struct {
	Metric     map[string]string `json:"metric"`
	Values     [][]any           `json:"values"`
	Histograms [][]any           `json:"histograms,omitempty"`
}

func completeMatrix() []fixtureSeries {
	return []fixtureSeries{
		newFixtureSeries(requestsMetric, "200.9", "101.1", "150.2"),
		newFixtureSeries(errorsMetric, "1", "2", "0"),
		newFixtureSeries(latencyMetric, "70.1", "51", "79.3"),
	}
}

func newFixtureSeries(name, first, second, third string) fixtureSeries {
	return fixtureSeries{
		Metric: map[string]string{"__name__": name, "namespace": "payments", "deployment": "checkout", "deployment_uid": "uid"},
		Values: [][]any{{int64(1700000035), first}, {int64(1700000065), second}, {int64(1700000095), third}},
	}
}

func changeSample(metric int, value string) func([]fixtureSeries) []fixtureSeries {
	return func(series []fixtureSeries) []fixtureSeries {
		series[metric].Values[1][1] = value
		return series
	}
}

func writeMatrix(t *testing.T, w http.ResponseWriter, series []fixtureSeries) {
	t.Helper()
	if err := json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": series}}); err != nil {
		t.Error(err)
	}
}
