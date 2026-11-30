package incident

import (
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
)

func recordEvents(record *api.Incident, previous api.IncidentPhase, previousOccurrences int64, now time.Time) error {
	if record.UID == "" || record.Spec.Initial.DetectedAt.IsZero() {
		return nil
	}
	var pending []eventing.Finding
	add := func(kind string, at time.Time) {
		pending = append(pending, eventing.Finding{
			Type: kind, Rule: record.Spec.Rule, Version: record.Spec.RuleVersion, Target: record.Spec.Target, ObservedAt: at,
		})
	}
	if previousOccurrences == 0 {
		add(api.FaultDetected, record.Spec.Initial.DetectedAt.Time)
	} else if record.Status.Occurrences > previousOccurrences {
		add(api.FaultDetected, now)
	}
	if (previous == api.IncidentOpen || previous == "") && record.Status.Phase == api.IncidentResolved {
		add(api.FaultRecovered, now)
	}
	origin := api.EventOrigin{Kind: "Incident", Name: record.Name, UID: record.UID}
	return eventing.Record(&record.Status.Outbox, origin, pending...)
}
