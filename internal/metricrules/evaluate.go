package metricrules

import (
	"math"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	Healthy = "Healthy"
	Firing  = "Firing"
	Unknown = "Unknown"

	TrafficStep    = 30 * time.Second
	CapacityStep   = time.Minute
	MaxSampleValue = 1 << 53
)

type TrafficPoint struct {
	At               time.Time
	Requests, Errors int64
}

type CapacityPoint struct {
	At                  time.Time
	Available, Capacity int64
}

func evaluateSLO(rule api.SLORule, points []TrafficPoint, end time.Time) api.MetricAssessment {
	long := int(time.Duration(rule.LongSeconds) * time.Second / TrafficStep)
	short := int(time.Duration(rule.ShortSeconds) * time.Second / TrafficStep)
	points = completeTail(points, long, TrafficStep, end, func(point TrafficPoint) time.Time { return point.At })
	if points == nil {
		return unavailable("IncompleteWindow")
	}
	var longRequests, shortRequests, longErrors, shortErrors int64
	for i, point := range points {
		if point.Requests < 0 || point.Requests > MaxSampleValue || point.Errors < 0 || point.Errors > point.Requests {
			return unavailable("InvalidTraffic")
		}
		longRequests += point.Requests
		longErrors += point.Errors
		if i >= long-short {
			shortRequests += point.Requests
			shortErrors += point.Errors
		}
	}
	if shortRequests < rule.MinRequests || longRequests < rule.MinRequests {
		return unavailable("InsufficientTraffic")
	}
	burn := func(errors, requests int64) float64 {
		return 10000000 * float64(errors) / (float64(requests) * float64(10000-rule.ObjectiveBPS))
	}
	shortBurn, longBurn := burn(shortErrors, shortRequests), burn(longErrors, longRequests)
	through := metav1.NewTime(points[long-1].At.UTC())
	result := api.MetricAssessment{State: Healthy, Reason: "WithinBurnThresholds", DataThrough: &through,
		ShortBurnMilli: int64(math.Round(shortBurn)), LongBurnMilli: int64(math.Round(longBurn))}
	if shortBurn >= float64(rule.ShortBurnMilli) && longBurn >= float64(rule.LongBurnMilli) {
		result.State, result.Reason = Firing, "ErrorBudgetBurn"
	}
	return result
}

func evaluateCapacity(rule api.CapacityRule, points []CapacityPoint, end time.Time) api.MetricAssessment {
	count := int(rule.LookbackMinutes) + 1
	points = completeTail(points, count, CapacityStep, end, func(point CapacityPoint) time.Time { return point.At })
	if points == nil {
		return unavailable("IncompleteWindow")
	}
	latest := points[count-1]
	for _, point := range points {
		if point.Capacity != latest.Capacity || point.Capacity < 1 || point.Capacity > MaxSampleValue ||
			point.Available < 0 || point.Available > point.Capacity {
			return unavailable("UnstableCapacity")
		}
	}
	at := metav1.NewTime(latest.At.UTC())
	result := api.MetricAssessment{State: Healthy, Reason: "OutsideExhaustionHorizon", DataThrough: &at}
	var meanY float64
	for _, point := range points {
		meanY += float64(point.Available-latest.Available) / float64(count)
	}
	meanX := float64(count-1) / 2
	var xx, xy, yy float64
	for i, point := range points {
		x, y := float64(i)-meanX, float64(point.Available-latest.Available)-meanY
		xx += x * x
		xy += x * y
		yy += y * y
	}
	if latest.Available == 0 {
		seconds := int64(0)
		result.State, result.Reason, result.ExhaustionSeconds = Firing, "CapacityExhausted", &seconds
		return result
	}
	if yy == 0 {
		return result
	}
	if xy*xy < 0.9*xx*yy {
		return unavailable("UnreliableTrend")
	}
	if xy >= 0 {
		return result
	}
	seconds := 60 * float64(latest.Available) / (-xy / xx)
	if seconds <= float64(rule.HorizonMinutes)*60 {
		rounded := int64(math.Ceil(seconds))
		result.State, result.Reason, result.ExhaustionSeconds = Firing, "CapacityExhaustionPredicted", &rounded
	}
	return result
}

func completeTail[T any](points []T, count int, step time.Duration, end time.Time, timestamp func(T) time.Time) []T {
	if len(points) < count || count < 1 {
		return nil
	}
	tail := points[len(points)-count:]
	latest := timestamp(tail[len(tail)-1])
	if latest.After(end) || end.Sub(latest) >= step {
		return nil
	}
	for left, right := range tail[1:] {
		if timestamp(right).Sub(timestamp(tail[left])) != step {
			return nil
		}
	}
	return tail
}

func unavailable(reason string) api.MetricAssessment {
	return api.MetricAssessment{State: Unknown, Reason: reason}
}
