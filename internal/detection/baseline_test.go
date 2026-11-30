package detection

import (
	"testing"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

func TestBaselineFiltersHistoricalAndTransientSignals(t *testing.T) {
	now := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	pod := func(uid string) observation.Pod {
		return observation.Pod{Ref: observation.Ref{UID: uid, Kind: "Pod", Name: uid, Namespace: "prod"}}
	}
	failed, recovered, pending, transient := pod("failed"), pod("recovered"), pod("pending"), pod("transient")
	failed.CrashLoop, failed.LastOOMAt = true, now.Add(-time.Minute)
	recovered.Ready, recovered.LastOOMAt = true, now.Add(-time.Minute)
	pending.UnschedulableSince = now.Add(-time.Minute)
	transient.UnschedulableSince = now.Add(-time.Second)

	findings := Baseline(observation.Inventory{Pods: []observation.Pod{failed, recovered, pending, transient}}, now, 30*time.Second)
	if len(findings) != 3 {
		t.Fatalf("want three findings, got %#v", findings)
	}
	for _, finding := range findings {
		if finding.Target.UID != "failed" && finding.Target.UID != "pending" {
			t.Fatalf("unconfirmed fault: %#v", finding)
		}
	}
}

func TestBaselineRetainsTerminalOOMAndObservedNodeHeartbeatLoss(t *testing.T) {
	now := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	recent := now.Add(-time.Minute)
	results := Baseline(observation.Inventory{
		Pods: []observation.Pod{
			{Ref: observation.Ref{UID: "failed"}, Inactive: true, Failed: true, LastOOMAt: recent},
			{Ref: observation.Ref{UID: "succeeded"}, Inactive: true, LastOOMAt: recent},
			{Ref: observation.Ref{UID: "deleting"}, Inactive: true, Failed: true, Deleting: true, LastOOMAt: recent},
		},
		Nodes: []observation.Node{
			{Ref: observation.Ref{UID: "unreachable"}, UnreachableSince: recent},
			{Ref: observation.Ref{UID: "missing-condition"}},
		},
	}, now, 30*time.Second)
	if len(results) != 2 || results[0].Code != "pod.oom_killed" || results[0].Target.UID != "failed" ||
		results[1].Code != "node.unreachable" {
		t.Fatalf("unexpected findings %#v", results)
	}
}
