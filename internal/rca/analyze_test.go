package rca

import (
	"testing"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
)

func TestAnalyzeKeepsCandidateEvidenceAndCounterevidence(t *testing.T) {
	input := api.TopologySnapshot{Quality: api.EvidenceComplete, Pods: []api.PodEvidence{
		{UID: "pull", ImagePullBlocked: true},
		{UID: "unscheduled", SchedulingBlocked: true},
		{UID: "ready", Scheduled: true, Ready: true},
		{UID: "deleting", ImagePullBlocked: true, Inactive: true},
	}}
	result := Analyze(input)
	if result.Conclusion != "Unconfirmed" || len(result.Candidates) != 2 {
		t.Fatalf("unexpected analysis: %#v", result)
	}
	for i, expected := range []struct{ code, uid string }{
		{"SchedulingBlocked", "unscheduled"}, {"ImagePullBlocked", "pull"},
	} {
		got := result.Candidates[i]
		if got.Code != expected.code || len(got.SupportingPods) != 1 || got.SupportingPods[0] != types.UID(expected.uid) ||
			len(got.CounterEvidencePods) != 1 || got.CounterEvidencePods[0] != "ready" {
			t.Fatalf("unexpected candidate: %#v", got)
		}
	}
}

func TestAnalyzeUnknownTopologyMakesNoClaim(t *testing.T) {
	result := Analyze(api.TopologySnapshot{Quality: api.EvidenceUnknown, Pods: []api.PodEvidence{{UID: "unusable", ImagePullBlocked: true}}})
	if result.Conclusion != "InsufficientEvidence" || len(result.Candidates) != 0 {
		t.Fatalf("unexpected analysis: %#v", result)
	}
}
