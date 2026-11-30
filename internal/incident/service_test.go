package incident

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	meta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestServiceReconcilesFromPersistedIncident(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 29, 1, 0, 0, 0, time.UTC)
	reader := &testReader{snapshot: observation.Deployment{
		UID: "original", Generation: 1, ObservedGeneration: 1,
		DesiredReplicas: 2, AvailableReplicas: 1, Availability: observation.Unavailable, AvailabilitySince: now.Add(-time.Minute),
	}}
	store := &testStore{}
	config := Config{Namespace: "prod", ClusterID: "cluster-a", Retention: time.Hour, Recheck: time.Minute, UnavailableFor: 30 * time.Second}
	newService := func() *Service { return NewService(config, reader, store, func() time.Time { return now }) }

	service := newService()
	if _, err := service.ReconcileDeployment(ctx, "other", "api"); err != nil || reader.reads != 0 {
		t.Fatalf("out of scope read: %v, calls %d", err, reader.reads)
	}
	for range 2 {
		if _, err := service.ReconcileDeployment(ctx, "prod", "api"); err != nil {
			t.Fatal(err)
		}
	}
	key := service.DeploymentIncidentName("prod", "api", "original")
	if store.record == nil || store.record.Name != key || store.record.Spec.Target.UID != "original" {
		t.Fatalf("unexpected record: %#v", store.record)
	}

	reconcile := func(want api.IncidentPhase, wantCondition metav1.ConditionStatus, wantErr error) {
		t.Helper()
		_, err := service.ReconcileIncident(ctx, "prod", key)
		condition := meta.FindStatusCondition(store.record.Status.Conditions, availabilityCondition)
		if !errors.Is(err, wantErr) || store.record.Status.Phase != want || condition == nil || condition.Status != wantCondition {
			t.Fatalf("phase %s, condition %#v, error %v", store.record.Status.Phase, condition, err)
		}
	}
	reconcile(api.IncidentOpen, metav1.ConditionFalse, nil)
	reconcile(api.IncidentOpen, metav1.ConditionFalse, nil)
	if store.writes != 1 {
		t.Fatalf("duplicate detection caused a status write: %d", store.writes)
	}

	service = newService()
	unavailable := errors.New("observation unavailable")
	reader.err = unavailable
	reconcile(api.IncidentOpen, metav1.ConditionUnknown, unavailable)

	reader.err = nil
	reader.snapshot.Availability = observation.Available
	reconcile(api.IncidentResolved, metav1.ConditionTrue, nil)

	reader.snapshot.Availability = observation.Unavailable
	reader.snapshot.AvailabilitySince = now.Add(-10 * time.Second)
	delay, err := service.ReconcileIncident(ctx, "prod", key)
	if err != nil || delay != 20*time.Second {
		t.Fatalf("recurrent shortfall recheck = %s, error %v", delay, err)
	}
	now = now.Add(delay)
	reconcile(api.IncidentOpen, metav1.ConditionFalse, nil)
	if store.record.Status.Occurrences != 2 {
		t.Fatalf("expected second confirmed occurrence, got %#v", store.record.Status)
	}

	now = now.Add(time.Hour)
	reader.snapshot.UID = "replacement"
	reconcile(api.IncidentClosed, metav1.ConditionUnknown, nil)
	if store.record.Status.Conditions[0].Reason != "TargetReplaced" {
		t.Fatalf("unexpected closure: %#v", store.record.Status)
	}

	now = now.Add(time.Hour)
	if _, err := service.ReconcileIncident(ctx, "prod", key); err != nil || store.record != nil {
		t.Fatalf("expired record retained: %#v, %v", store.record, err)
	}
}

type testReader struct {
	snapshot observation.Deployment
	err      error
	reads    int
}

func (r *testReader) ReadDeployment(context.Context, string, string) (observation.Deployment, error) {
	r.reads++
	return r.snapshot, r.err
}

type testStore struct {
	record *api.Incident
	writes int
}

func (s *testStore) Get(context.Context, string, string) (*api.Incident, error) {
	return s.record.DeepCopy(), nil
}

func (s *testStore) Ensure(_ context.Context, record *api.Incident) error {
	if s.record == nil {
		s.record = record.DeepCopy()
		s.record.Generation = 1
	}
	return nil
}

func (s *testStore) UpdateStatus(_ context.Context, record *api.Incident) error {
	s.record = record.DeepCopy()
	s.writes++
	return nil
}

func (s *testStore) Delete(_ context.Context, _ *api.Incident) error {
	s.record = nil
	return nil
}
