package eventing

import (
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
)

func TestOutboxIdentityRetriesAndRecurrences(t *testing.T) {
	target := api.TargetRef{Tenant: "prod", ClusterID: "cluster", APIVersion: "apps/v1", Kind: "Deployment", Namespace: "prod", Name: "app", UID: "app-uid"}
	origin := api.EventOrigin{Kind: "ReliabilityReport", Name: "namespace-overview", UID: "report-uid"}
	at := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	entry := Finding{Type: api.RiskDetected, Rule: "deployment.single_replica", Version: "namespace/v1", Target: target, ObservedAt: at}
	var first api.Outbox
	if err := RecordFindings(&first, origin, []Finding{entry, entry}, true); err != nil {
		t.Fatal(err)
	}
	if len(first.Pending) != 1 || first.Pending[0].ID == first.Pending[0].Fingerprint {
		t.Fatalf("bad initial outbox %#v", first)
	}
	var retry api.Outbox
	if err := RecordFindings(&retry, origin, []Finding{entry}, true); err != nil || retry.Pending[0].ID != first.Pending[0].ID {
		t.Fatalf("id changed: %#v %v", retry, err)
	}
	if err := RecordFindings(&first, origin, []Finding{entry}, true); err != nil || len(first.Pending) != 1 {
		t.Fatalf("duplicate: %#v %v", first, err)
	}
	if err := RecordFindings(&first, origin, nil, false); err != nil || len(first.Active) != 1 {
		t.Fatalf("partial observation cleared deduplication state: %#v %v", first, err)
	}
	if err := RecordFindings(&first, origin, []Finding{entry}, false); err != nil || len(first.Pending) != 1 {
		t.Fatalf("partial observation duplicated finding: %#v %v", first, err)
	}
	if err := RecordFindings(&first, origin, nil, true); err != nil {
		t.Fatal(err)
	}
	if err := RecordFindings(&first, origin, []Finding{entry}, true); err != nil {
		t.Fatal(err)
	}
	if len(first.Pending) != 2 || first.Pending[0].ID == first.Pending[1].ID || first.Pending[0].Fingerprint != first.Pending[1].Fingerprint {
		t.Fatalf("bad recurrence: %#v", first)
	}
}
