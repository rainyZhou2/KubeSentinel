package prometheus

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/metricrules"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	availableBytesMetric = "kubeoperator:pvc_available:bytes"
	capacityBytesMetric  = "kubeoperator:pvc_capacity:bytes"
)

func (c *Client) Traffic(ctx context.Context, target observation.Ref, start, end time.Time) ([]metricrules.TrafficPoint, error) {
	pairs, err := c.pairedSamples(ctx, target, "deployment", requestsMetric, errorsMetric, start, end, metricrules.TrafficStep)
	points := make([]metricrules.TrafficPoint, len(pairs))
	for i, point := range pairs {
		points[i] = metricrules.TrafficPoint{At: point.at, Requests: point.first, Errors: point.second}
	}
	return points, err
}

func (c *Client) Capacity(ctx context.Context, target observation.Ref, start, end time.Time) ([]metricrules.CapacityPoint, error) {
	pairs, err := c.pairedSamples(ctx, target, "persistentvolumeclaim", availableBytesMetric, capacityBytesMetric, start, end, metricrules.CapacityStep)
	points := make([]metricrules.CapacityPoint, len(pairs))
	for i, point := range pairs {
		points[i] = metricrules.CapacityPoint{At: point.at, Available: point.first, Capacity: point.second}
	}
	return points, err
}

type pairedPoint struct {
	at            time.Time
	first, second int64
}

func (c *Client) pairedSamples(ctx context.Context, target observation.Ref, label, first, second string, start, end time.Time, step time.Duration) ([]pairedPoint, error) {
	if len(validation.IsDNS1123Label(target.Namespace)) != 0 || len(validation.IsDNS1123Subdomain(target.Name)) != 0 ||
		target.UID == "" || len(target.UID) > 128 || end.Sub(start) < step || end.Sub(start) > time.Hour+time.Minute {
		return nil, fmt.Errorf("invalid metric rule query scope or window")
	}
	uidLabel := label + "_uid"
	endMS := end.UnixMilli()
	selector := fmt.Sprintf(`{__name__=~"%s|%s",namespace=%s,%s=%s,%s=%s}[%dms]`,
		first, second, strconv.Quote(target.Namespace), label, strconv.Quote(target.Name), uidLabel,
		strconv.Quote(target.UID), endMS-start.UnixMilli()+1)
	rows, err := c.query(ctx, selector, time.UnixMilli(endMS))
	if err != nil || len(rows) != 2 {
		return nil, err
	}
	if rows[0].Metric["__name__"] == second {
		rows[0], rows[1] = rows[1], rows[0]
	}
	for i, name := range []string{first, second} {
		row := rows[i]
		if len(row.Metric) != 4 || row.Metric["__name__"] != name || row.Metric["namespace"] != target.Namespace ||
			row.Metric[label] != target.Name || row.Metric[uidLabel] != target.UID || len(row.Histograms) != 0 {
			return nil, nil
		}
	}
	values, counterpart := rows[0].Values, rows[1].Values
	if len(values) != len(counterpart) || len(values) > int(end.Sub(start)/step)+1 {
		return nil, nil
	}
	points := make([]pairedPoint, 0, len(values))
	for i, value := range values {
		at, a, ok := sample(value)
		otherTime, b, otherOK := sample(counterpart[i])
		if !ok || !otherOK || !at.Equal(otherTime) || !at.After(start.Add(-time.Millisecond)) || at.After(end) ||
			(i > 0 && !at.After(points[i-1].at)) || math.Trunc(a) != a || math.Trunc(b) != b {
			return nil, nil
		}
		points = append(points, pairedPoint{at: at, first: int64(a), second: int64(b)})
	}
	return points, nil
}
