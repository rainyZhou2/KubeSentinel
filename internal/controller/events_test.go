package controller

import (
	"testing"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
)

func TestOutboxRelistSchedulesDifferentHeadAtSameQueueLength(t *testing.T) {
	before := &api.Incident{Status: api.IncidentStatus{Outbox: api.Outbox{
		Sequence: 1, Pending: []api.EventEnvelope{{ID: "first"}},
	}}}
	after := before.DeepCopy()
	after.Status.Outbox.Sequence++
	after.Status.Outbox.Pending[0].ID = "second"
	if !readyOutboxUpdate(before, after) {
		t.Fatal("same-length queue with a new head was ignored")
	}
	if readyOutboxUpdate(after, after) {
		t.Fatal("identical queue was requeued")
	}
}
