package investigation

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/incident"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestInvestigationRetriesAcrossRestartAndCompletesPerOccurrence(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 29, 11, 0, 0, 0, time.UTC)
	target := api.TargetRef{Tenant: "prod", ClusterID: "cluster-a", APIVersion: "apps/v1", Kind: "Deployment", Namespace: "prod", Name: "api", UID: "uid"}
	rule := detection.DeploymentAvailabilityRule
	store := &testStatusStore{record: &api.Incident{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: incident.Name(target, rule), Generation: 1},
		Spec:       api.IncidentSpec{Target: target, Rule: rule},
		Status: api.IncidentStatus{
			Phase: api.IncidentOpen, Occurrences: 1,
			Conditions: []metav1.Condition{{Type: api.AvailabilityCondition, Status: metav1.ConditionFalse, ObservedGeneration: 1}},
		},
	}}
	failed := errors.New("source unavailable")
	collector := &testCollector{err: failed}
	newService := func() *Service {
		return NewService("prod", "cluster-a", store, collector, func() time.Time { return now })
	}

	service := newService()
	reconcile := func() (time.Duration, error) { return service.Reconcile(ctx, "prod", store.record.Name) }
	if _, err := reconcile(); !errors.Is(err, failed) {
		t.Fatalf("first attempt: %v", err)
	}
	first := store.record.Status.Investigation
	if first.Attempts != 1 || first.Topology.Quality != api.EvidenceUnknown || first.NextAttemptAt == nil {
		t.Fatalf("unexpected failed status: %#v", first)
	}

	service = newService()
	if delay, err := reconcile(); err != nil || delay <= 0 || collector.calls != 1 {
		t.Fatalf("restart should preserve retry schedule: delay %s, error %v, calls %d", delay, err, collector.calls)
	}
	now = first.NextAttemptAt.Time
	collector.err = nil
	if delay, err := reconcile(); err != nil || delay != 0 {
		t.Fatalf("successful retry: %s, %v", delay, err)
	}
	result := store.record.Status.Investigation
	if result.Attempts != 2 || result.Occurrence != 1 || result.Topology.Quality != api.EvidenceComplete || result.NextAttemptAt != nil {
		t.Fatalf("unexpected successful status: %#v", result)
	}
	if _, err := reconcile(); err != nil || collector.calls != 2 || store.writes != 2 {
		t.Fatalf("completed investigation was repeated: calls %d, writes %d, err %v", collector.calls, store.writes, err)
	}

	store.record.Status.Occurrences++
	if _, err := reconcile(); err != nil || store.record.Status.Investigation.Occurrence != 2 || store.record.Status.Investigation.Attempts != 1 {
		t.Fatalf("reopened incident did not start a new investigation: %v", err)
	}

	store.record.Spec.Target.ClusterID = "another-cluster"
	store.record.Status.Occurrences++
	if _, err := reconcile(); err != nil || collector.calls != 3 {
		t.Fatalf("untrusted scope triggered collection: calls %d, error %v", collector.calls, err)
	}
}

type testCollector struct {
	err   error
	calls int
}

func (c *testCollector) Collect(context.Context, api.TargetRef) (api.TopologySnapshot, error) {
	c.calls++
	if c.err != nil {
		return api.TopologySnapshot{Quality: api.EvidenceUnknown, Reason: "SourceUnavailable"}, c.err
	}
	return api.TopologySnapshot{Quality: api.EvidenceComplete, Reason: "Collected"}, nil
}

type testStatusStore struct {
	record *api.Incident
	writes int
	prune  bool
}

func (s *testStatusStore) Get(context.Context, string, string) (*api.Incident, error) {
	return s.record.DeepCopy(), nil
}

func (s *testStatusStore) UpdateStatus(_ context.Context, record *api.Incident) error {
	if s.prune {
		record.Status.Investigation = nil
	}
	s.record = record.DeepCopy()
	s.writes++
	return nil
}

func TestInvestigationRejectsSuccessWhenOldSchemaPrunesStatus(t *testing.T) {
	target := api.TargetRef{Tenant: "prod", ClusterID: "cluster-a", APIVersion: "apps/v1", Kind: "Deployment", Namespace: "prod", Name: "api", UID: "uid"}
	rule := detection.DeploymentAvailabilityRule
	record := &api.Incident{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: incident.Name(target, rule), Generation: 1},
		Spec:       api.IncidentSpec{Target: target, Rule: rule},
		Status: api.IncidentStatus{
			Phase: api.IncidentOpen, Occurrences: 1, Conditions: []metav1.Condition{
				{Type: api.AvailabilityCondition, Status: metav1.ConditionFalse, ObservedGeneration: 1},
			},
		},
	}
	store := &testStatusStore{record: record, prune: true}
	service := NewService("prod", "cluster-a", store, &testCollector{}, time.Now)
	if _, err := service.Reconcile(context.Background(), "prod", record.Name); !errors.Is(err, ErrStatusNotPersisted) {
		t.Fatalf("schema pruning error = %v", err)
	}
}
