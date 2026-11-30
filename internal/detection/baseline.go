package detection

import (
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

const recentExitWindow = 5 * time.Minute

func Baseline(inventory observation.Inventory, now time.Time, window time.Duration) []observation.Signal {
	var signals []observation.Signal
	for _, workload := range inventory.Deployments {
		if !workload.Deleting && DeploymentAvailability(workload.Deployment, now, window).Outcome == Firing {
			signals = append(signals, observation.Signal{Code: DeploymentAvailabilityRule, Target: workload.Ref, Since: workload.AvailabilitySince})
		}
	}
	for _, pod := range inventory.Pods {
		if pod.Deleting || (pod.Inactive && !pod.Failed) {
			continue
		}
		var loopSince time.Time
		if !pod.Ready && !pod.PreviousFailureAt.IsZero() && !pod.LastFailureAt.After(now) &&
			pod.LastFailureAt.After(pod.PreviousFailureAt) && now.Sub(pod.PreviousFailureAt) <= recentExitWindow {
			loopSince = pod.PreviousFailureAt
		}
		if !pod.Inactive && (pod.CrashLoop || !loopSince.IsZero()) {
			signals = append(signals, observation.Signal{Code: "pod.crash_loop", Target: pod.Ref, Since: loopSince})
		}
		if age := now.Sub(pod.LastOOMAt); !pod.LastOOMAt.IsZero() && !pod.Ready && age >= 0 && age <= recentExitWindow {
			signals = append(signals, observation.Signal{Code: "pod.oom_killed", Target: pod.Ref, Since: pod.LastOOMAt})
		}
		if !pod.Inactive && !pod.UnschedulableSince.IsZero() && now.Sub(pod.UnschedulableSince) >= window {
			signals = append(signals, observation.Signal{Code: "pod.unschedulable", Target: pod.Ref, Since: pod.UnschedulableSince})
		}
	}
	for _, node := range inventory.Nodes {
		if !node.UnreachableSince.IsZero() && now.Sub(node.UnreachableSince) >= window {
			signals = append(signals, observation.Signal{Code: "node.unreachable", Target: node.Ref, Since: node.UnreachableSince})
		}
		if !node.NotReadySince.IsZero() && now.Sub(node.NotReadySince) >= window {
			signals = append(signals, observation.Signal{Code: "node.not_ready", Target: node.Ref, Since: node.NotReadySince})
		}
	}
	return signals
}
