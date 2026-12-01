package prometheus

import (
	"encoding/json"
	"math"
	"strconv"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const maxExactInt = 1 << 53

func aggregate(rows []series, namespace, deployment, uid string, start, end time.Time) *api.SLIWindow {
	if len(rows) != 3 {
		return nil
	}
	metrics := make(map[string][][]json.RawMessage, len(rows))
	for _, row := range rows {
		if len(row.Metric) != 4 || row.Metric["namespace"] != namespace || row.Metric["deployment"] != deployment ||
			row.Metric["deployment_uid"] != uid || len(row.Histograms) != 0 {
			return nil
		}
		metrics[row.Metric["__name__"]] = row.Values
	}
	requests, failures, latencies := metrics[requestsMetric], metrics[errorsMetric], metrics[latencyMetric]
	if count := len(requests); count == 0 || count > int(end.Sub(start)/segment) || len(failures) != count || len(latencies) != count {
		return nil
	}

	var total, worstRate, worstLatency float64
	var first, last time.Time
	for i := range requests {
		endsAt, requestCount, ok := sample(requests[i])
		errorsAt, errorCount, errorsOK := sample(failures[i])
		latencyAt, p95, latencyOK := sample(latencies[i])
		if !ok || !errorsOK || !latencyOK || !endsAt.Equal(errorsAt) || !endsAt.Equal(latencyAt) ||
			requestCount < 1 || errorCount > requestCount || p95 > math.MaxInt32 {
			return nil
		}
		if i == 0 {
			first = endsAt.Add(-segment)
		} else if endsAt.Sub(last) != segment {
			return nil
		}
		last = endsAt
		total += requestCount
		worstRate = max(worstRate, errorCount*10000/requestCount)
		worstLatency = max(worstLatency, p95)
	}
	if first.Before(start) || first.Sub(start) >= segment || last.After(end) || end.Sub(last) >= segment || total > maxExactInt {
		return nil
	}
	return &api.SLIWindow{
		Start:        metav1.NewMicroTime(first),
		End:          metav1.NewMicroTime(last),
		Requests:     int64(total),
		ErrorRateBPS: int32(math.Ceil(worstRate)),
		P95Millis:    int32(math.Ceil(worstLatency)),
	}
}

func sample(fields []json.RawMessage) (time.Time, float64, bool) {
	if len(fields) != 2 {
		return time.Time{}, 0, false
	}
	stamp, ok := sampleTime(string(fields[0]))
	if !ok {
		return time.Time{}, 0, false
	}
	var encoded string
	if err := json.Unmarshal(fields[1], &encoded); err != nil {
		return time.Time{}, 0, false
	}
	value, err := strconv.ParseFloat(encoded, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || value < 0 || value > maxExactInt {
		return time.Time{}, 0, false
	}
	return stamp, value, true
}

func sampleTime(encoded string) (time.Time, bool) {
	whole, fraction, hasFraction := strings.Cut(encoded, ".")
	seconds, err := strconv.ParseInt(whole, 10, 64)
	if err != nil || seconds <= math.MinInt64/1000 || seconds >= math.MaxInt64/1000 {
		return time.Time{}, false
	}
	if !hasFraction {
		return time.Unix(seconds, 0).UTC(), true
	}
	if len(fraction) == 0 || len(fraction) > 3 {
		return time.Time{}, false
	}
	ms, err := strconv.ParseInt((fraction + "00")[:3], 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	if strings.HasPrefix(whole, "-") {
		ms = -ms
	}
	return time.Unix(seconds, ms*int64(time.Millisecond)).UTC(), true
}
