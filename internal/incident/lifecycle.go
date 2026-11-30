package incident

import (
	"math"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const availabilityCondition = api.AvailabilityCondition

type assessment struct {
	outcome      detection.Outcome
	reason       string
	message      string
	gone         bool
	recheckAfter time.Duration
}

func transition(record *api.Incident, current assessment, now time.Time) bool {
	status := &record.Status
	if status.Phase == api.IncidentClosed {
		return false
	}

	phase, occurrences := status.Phase, status.Occurrences
	if phase == "" {
		status.Phase = api.IncidentOpen
		status.Occurrences = 1
	}

	at := metav1.NewTime(now.UTC().Truncate(time.Second))
	condition := metav1.Condition{
		Type: availabilityCondition, Status: metav1.ConditionUnknown,
		Reason: current.reason, Message: current.message,
		ObservedGeneration: record.Generation, LastTransitionTime: at,
	}
	switch {
	case current.gone:
		status.Phase = api.IncidentClosed
		status.FinishedAt = &at
	case current.outcome == detection.Firing:
		if status.Phase == api.IncidentResolved && status.Occurrences < math.MaxInt64 {
			status.Occurrences++
		}
		status.Phase = api.IncidentOpen
		status.FinishedAt = nil
		condition.Status = metav1.ConditionFalse
	case current.outcome == detection.Healthy:
		if status.Phase != api.IncidentResolved {
			status.Phase = api.IncidentResolved
			status.FinishedAt = &at
		}
		condition.Status = metav1.ConditionTrue
	}

	conditionChanged := meta.SetStatusCondition(&status.Conditions, condition)
	return conditionChanged || phase != status.Phase || occurrences != status.Occurrences
}
