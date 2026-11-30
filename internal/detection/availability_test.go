package detection

import (
	"testing"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

func TestDeploymentAvailability(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		generation, observed int64
		desired, available   int32
		condition            observation.Availability
		outcome              Outcome
		reason               string
	}{
		{"unknown generation", 1, 0, 3, 1, observation.Unavailable, Unknown, "GenerationPending"},
		{"new rollout", 2, 1, 3, 1, observation.Unavailable, Unknown, "GenerationPending"},
		{"inconsistent generation", 1, 2, 3, 1, observation.Unavailable, Unknown, "GenerationPending"},
		{"missing condition", 1, 1, 3, 1, observation.AvailabilityUnknown, Unknown, "AvailabilityUnknown"},
		{"below minimum", 1, 1, 3, 1, observation.Unavailable, Firing, "MinimumReplicasUnavailable"},
		{"within rollout budget", 1, 1, 3, 2, observation.Available, Healthy, "MinimumReplicasAvailable"},
		{"contradictory condition", 1, 1, 3, 3, observation.Unavailable, Unknown, "AvailabilityInconsistent"},
		{"zero available with true condition", 1, 1, 3, 0, observation.Available, Unknown, "NoAvailableReplicas"},
		{"scaled to zero", 1, 1, 0, 0, observation.Available, Unknown, "ScaledToZero"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)
			result := DeploymentAvailability(observation.Deployment{
				Generation: tc.generation, ObservedGeneration: tc.observed,
				DesiredReplicas: tc.desired, AvailableReplicas: tc.available, Availability: tc.condition,
				AvailabilitySince: now.Add(-time.Minute),
			}, now, 30*time.Second)
			if result.Outcome != tc.outcome || result.Reason != tc.reason {
				t.Fatalf("got %#v; want %s (%s)", result, tc.outcome, tc.reason)
			}
		})
	}
}

func TestAvailabilityWaitsForSustainedFailure(t *testing.T) {
	now := time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)
	window := 30 * time.Second
	workload := observation.Deployment{
		Generation: 1, ObservedGeneration: 1, DesiredReplicas: 2, AvailableReplicas: 1,
		Availability: observation.Unavailable, AvailabilitySince: now.Add(-10 * time.Second),
	}
	result := DeploymentAvailability(workload, now, window)
	if result.Outcome != Pending || result.RecheckAfter != 20*time.Second {
		t.Fatalf("expected pending observation; got %#v", result)
	}
	result = DeploymentAvailability(workload, now.Add(20*time.Second), window)
	if result.Outcome != Firing || result.RecheckAfter != 0 {
		t.Fatalf("expected sustained failure; got %#v", result)
	}
	workload.AvailabilitySince = time.Time{}
	if result := DeploymentAvailability(workload, now, window); result.Outcome != Unknown {
		t.Fatalf("missing timestamp must remain unknown; got %#v", result)
	}
}

func TestFutureAvailabilityTimestampRechecksWithoutAWatchUpdate(t *testing.T) {
	now := time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)
	workload := observation.Deployment{
		Generation: 1, ObservedGeneration: 1, DesiredReplicas: 1,
		Availability: observation.Unavailable, AvailabilitySince: now.Add(5 * time.Second),
	}
	result := DeploymentAvailability(workload, now, 30*time.Second)
	if result.Outcome != Unknown || result.RecheckAfter != 5*time.Second {
		t.Fatalf("expected clock-skew recheck, got %#v", result)
	}
	result = DeploymentAvailability(workload, now.Add(35*time.Second), 30*time.Second)
	if result.Outcome != Firing {
		t.Fatalf("expected firing at confirmation window, got %#v", result)
	}
}
