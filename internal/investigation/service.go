package investigation

import (
	"context"
	"errors"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/incident"
	"github.com/rainyZhou2/KubeOperator/internal/rca"
	"github.com/rainyZhou2/KubeOperator/internal/topology"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	maxAttempts   = 3
	collectBudget = 5 * time.Second
	retryInterval = 15 * time.Second
)

var ErrStatusNotPersisted = errors.New("Incident investigation status was not persisted; update the Incident CRD before running this Operator")

type StatusStore interface {
	Get(ctx context.Context, namespace, name string) (*api.Incident, error)
	UpdateStatus(context.Context, *api.Incident) error
}

type Service struct {
	namespace string
	clusterID string
	store     StatusStore
	collector topology.Collector
	now       func() time.Time
}

func NewService(namespace, clusterID string, store StatusStore, collector topology.Collector, now func() time.Time) *Service {
	return &Service{namespace: namespace, clusterID: clusterID, store: store, collector: collector, now: now}
}

func NeedsInvestigation(record *api.Incident) bool {
	if record == nil || !record.DeletionTimestamp.IsZero() || record.Status.Phase != api.IncidentOpen ||
		record.Status.Occurrences < 1 {
		return false
	}
	available := meta.FindStatusCondition(record.Status.Conditions, api.AvailabilityCondition)
	if available == nil || available.Status != metav1.ConditionFalse || available.ObservedGeneration != record.Generation {
		return false
	}
	snapshot := record.Status.Investigation
	if snapshot == nil || snapshot.Occurrence != record.Status.Occurrences {
		return true
	}
	return snapshot.Topology.Quality == api.EvidenceUnknown && snapshot.Attempts < maxAttempts
}

func (s *Service) Reconcile(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.namespace {
		return 0, nil
	}
	record, err := s.store.Get(ctx, namespace, name)
	if err != nil || !NeedsInvestigation(record) || !s.owns(record) {
		return 0, err
	}

	now := s.now()
	started := metav1.NewTime(now.UTC())
	attempt := int32(1)
	if previous := record.Status.Investigation; previous != nil && previous.Occurrence == record.Status.Occurrences {
		if previous.NextAttemptAt != nil && previous.NextAttemptAt.After(now) {
			return previous.NextAttemptAt.Sub(now), nil
		}
		started = previous.StartedAt
		attempt = previous.Attempts + 1
	}

	collectionCtx, cancel := context.WithTimeout(ctx, collectBudget)
	snapshot, collectErr := s.collector.Collect(collectionCtx, record.Spec.Target)
	cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}

	captured := metav1.NewTime(s.now().UTC())
	result := &api.InvestigationStatus{
		Occurrence: record.Status.Occurrences, Attempts: attempt, StartedAt: started, SampleStartedAt: metav1.NewTime(now.UTC()), ObservedAt: captured,
		Topology: snapshot, Analysis: rca.Analyze(snapshot),
	}
	var delay time.Duration
	if snapshot.Quality == api.EvidenceUnknown && attempt < maxAttempts {
		delay = time.Duration(attempt) * retryInterval
		next := metav1.NewTime(captured.Add(delay))
		result.NextAttemptAt = &next
	}

	record.Status.Investigation = result
	if err := s.store.UpdateStatus(ctx, record); err != nil {
		return 0, errors.Join(collectErr, err)
	}
	persisted, err := s.store.Get(ctx, namespace, name)
	if err != nil {
		return 0, errors.Join(collectErr, err)
	}
	if persisted == nil || persisted.UID != record.UID || persisted.Status.Occurrences != result.Occurrence {
		return 0, collectErr
	}
	saved := persisted.Status.Investigation
	if saved == nil || saved.Occurrence != result.Occurrence || saved.Attempts != result.Attempts ||
		saved.Topology.Quality != result.Topology.Quality || saved.Analysis.RuleVersion != result.Analysis.RuleVersion {
		return 0, errors.Join(collectErr, ErrStatusNotPersisted)
	}
	return delay, collectErr
}

func (s *Service) owns(record *api.Incident) bool {
	ref := record.Spec.Target
	return record.Namespace == s.namespace && ref.Namespace == s.namespace && ref.Tenant == s.namespace &&
		ref.ClusterID == s.clusterID && ref.APIVersion == "apps/v1" && ref.Kind == "Deployment" && ref.UID != "" &&
		record.Spec.Rule == detection.DeploymentAvailabilityRule && record.Name == incident.Name(ref, record.Spec.Rule)
}
