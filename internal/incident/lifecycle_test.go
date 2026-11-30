package incident

import (
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
)

func TestLifecyclePreservesUnknownAndReopens(t *testing.T) {
	at := time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)
	in := &api.Incident{}
	in.Generation = 1
	for _, step := range []struct {
		assessment  assessment
		phase       api.IncidentPhase
		occurrences int64
		changed     bool
	}{
		{assessment{outcome: detection.Firing, reason: "MinimumReplicasUnavailable"}, api.IncidentOpen, 1, true},
		{assessment{outcome: detection.Firing, reason: "MinimumReplicasUnavailable"}, api.IncidentOpen, 1, false},
		{assessment{outcome: detection.Unknown, reason: "GenerationPending"}, api.IncidentOpen, 1, true},
		{assessment{outcome: detection.Healthy, reason: "MinimumReplicasAvailable"}, api.IncidentResolved, 1, true},
		{assessment{outcome: detection.Firing, reason: "MinimumReplicasUnavailable"}, api.IncidentOpen, 2, true},
		{assessment{gone: true, reason: "TargetReplaced"}, api.IncidentClosed, 2, true},
	} {
		previous := *in.Status.DeepCopy()
		at = at.Add(time.Minute)
		changed := transition(in, step.assessment, at)
		if changed != step.changed || in.Status.Phase != step.phase || in.Status.Occurrences != step.occurrences {
			t.Fatalf("previous %#v, after %#v, changed %t", previous, in.Status, changed)
		}
		if len(in.Status.Conditions) != 1 || in.Status.Conditions[0].ObservedGeneration != 1 {
			t.Fatalf("unexpected conditions: %#v", in.Status.Conditions)
		}
		if !changed && !in.Status.Conditions[0].LastTransitionTime.Equal(&previous.Conditions[0].LastTransitionTime) {
			t.Fatal("duplicate observation changed the condition timestamp")
		}
	}
}

func TestIdentityIncludesScopeUIDAndRule(t *testing.T) {
	ref := api.TargetRef{Tenant: "team-a", ClusterID: "cluster-a", APIVersion: "apps/v1", Kind: "Deployment", Namespace: "team-a", Name: "api", UID: "uid-1"}
	name := Name(ref, "deployment.availability")
	for _, mutate := range []func(*api.TargetRef){
		func(r *api.TargetRef) { r.Tenant = "team-b" },
		func(r *api.TargetRef) { r.ClusterID = "cluster-b" },
		func(r *api.TargetRef) { r.UID = "uid-2" },
	} {
		next := ref
		mutate(&next)
		if Name(next, "deployment.availability") == name {
			t.Fatalf("duplicate identity for %#v", next)
		}
	}
	if name != Name(ref, "deployment.availability") || name == Name(ref, "other.rule") {
		t.Fatal("rule identity is unstable")
	}
}
