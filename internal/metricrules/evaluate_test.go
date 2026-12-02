package metricrules

import (
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
)

func TestBudgetBurnUsesBothCompleteTrafficWeightedWindows(t *testing.T) {
	end := time.Unix(1800, 0)
	rule := api.SLORule{ObjectiveBPS: 9900, ShortSeconds: 60, LongSeconds: 120, ShortBurnMilli: 2000, LongBurnMilli: 2000, MinRequests: 100}
	points := []TrafficPoint{
		{end.Add(-90 * time.Second), 1000, 0}, {end.Add(-60 * time.Second), 1000, 0},
		{end.Add(-30 * time.Second), 100, 10}, {end, 100, 10},
	}
	if result := evaluateSLO(rule, points, end); result.State != Healthy || result.ShortBurnMilli != 10000 || result.LongBurnMilli != 909 {
		t.Fatalf("a short burst should be weighted by actual traffic and require a sustained breach: %+v", result)
	}
	points[0].Errors, points[1].Errors = 80, 80
	if result := evaluateSLO(rule, points, end); result.State != Firing {
		t.Fatalf("both windows exceed the budget limit: %+v", result)
	}
	if result := evaluateSLO(rule, append(points[:1:1], points[2:]...), end); result.State != Unknown {
		t.Fatalf("a missing segment cannot prove health: %+v", result)
	}
	if result := evaluateSLO(rule, points, end.Add(time.Minute)); result.State != Unknown {
		t.Fatalf("stale data cannot prove health: %+v", result)
	}
}

func TestCapacityPredictionRejectsChangedCapacityAndOneTimeDrops(t *testing.T) {
	end := time.Unix(1800, 0)
	rule := api.CapacityRule{LookbackMinutes: 15, HorizonMinutes: 10}
	points := make([]CapacityPoint, 16)
	for i := range points {
		points[i] = CapacityPoint{end.Add(time.Duration(i-15) * time.Minute), int64(200 - 10*i), 1000}
	}
	if result := evaluateCapacity(rule, points, end); result.State != Firing || result.ExhaustionSeconds == nil || *result.ExhaustionSeconds != 300 {
		t.Fatalf("steady growth should predict exhaustion in five minutes: %+v", result)
	}
	points[0].Capacity = 800
	if result := evaluateCapacity(rule, points, end); result.State != Unknown {
		t.Fatalf("a resize invalidates the evidence window: %+v", result)
	}
	for i := range points[:15] {
		points[i].Capacity, points[i].Available = 1000, 200
	}
	if result := evaluateCapacity(rule, points, end); result.State != Unknown {
		t.Fatalf("a one-time change is not a stable trend: %+v", result)
	}
}
