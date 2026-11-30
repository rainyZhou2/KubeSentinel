package detection

import (
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

const (
	DeploymentAvailabilityRule    = "deployment.availability"
	DeploymentAvailabilityVersion = "1"
)

type Outcome string

const (
	Unknown Outcome = "Unknown"
	Healthy Outcome = "Healthy"
	Pending Outcome = "Pending"
	Firing  Outcome = "Firing"
)

type Finding struct {
	Outcome      Outcome
	Reason       string
	Message      string
	RecheckAfter time.Duration
}

func DeploymentAvailability(workload observation.Deployment, now time.Time, window time.Duration) Finding {
	switch {
	case workload.Generation < 1 || workload.ObservedGeneration != workload.Generation:
		return Finding{Unknown, "GenerationPending", "The Deployment controller has yet to report the current generation.", 0}
	case workload.DesiredReplicas == 0:
		return Finding{Unknown, "ScaledToZero", "The Deployment is scaled to zero.", 0}
	case workload.Availability != observation.Available && workload.Availability != observation.Unavailable:
		return Finding{Unknown, "AvailabilityUnknown", "The Deployment controller has yet to report a conclusive availability condition.", 0}
	case workload.AvailabilitySince.IsZero():
		return Finding{Unknown, "InvalidAvailabilityTimestamp", "The availability condition has no usable transition timestamp.", 0}
	case workload.AvailabilitySince.After(now):
		recheck := min(workload.AvailabilitySince.Sub(now), time.Minute)
		return Finding{Unknown, "AvailabilityClockSkew", "The availability transition timestamp is ahead of the observer clock.", recheck}
	case workload.Availability == observation.Available && workload.AvailableReplicas == 0:
		return Finding{Unknown, "NoAvailableReplicas", "The rollout budget reports minimum availability while zero replicas are available.", 0}
	case workload.Availability == observation.Available:
		return Finding{Healthy, "MinimumReplicasAvailable", "The Deployment meets its minimum availability.", 0}
	case workload.AvailableReplicas >= workload.DesiredReplicas:
		return Finding{Unknown, "AvailabilityInconsistent", "The availability condition and replica counts disagree.", 0}
	default:
		remaining := workload.AvailabilitySince.Add(window).Sub(now)
		if remaining > 0 {
			return Finding{Pending, "AvailabilityWindowPending", "The Deployment has been unavailable for less than the configured observation window.", remaining}
		}
		return Finding{Firing, "MinimumReplicasUnavailable", "The Deployment controller reports sustained insufficient availability.", 0}
	}
}
