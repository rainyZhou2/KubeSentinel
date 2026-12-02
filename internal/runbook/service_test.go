package runbook

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestConsumePinsPlanAndDeduplicatesAcrossPolicyChanges(t *testing.T) {
	ctx := context.Background()
	store, reader, event := fixture()
	service := New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	if err := service.Consume(ctx, event); err != nil {
		t.Fatal(err)
	}
	run := store.run.DeepCopy()
	if run.Spec.Policy.Generation != 2 || run.Spec.Template.Version != "v1" ||
		run.Spec.Template.Hash == "" || len(run.Spec.Steps) != 2 {
		t.Fatalf("unpinned run %#v", run.Spec)
	}
	store.policy.Generation = 3
	store.policy.Spec.Mode = api.PolicyObserveOnly
	store.template.Spec.Steps = []api.RunbookStep{api.InspectTarget}
	if err := service.Consume(ctx, event); err != nil || store.creates != 1 {
		t.Fatalf("delivery under changed policy duplicated the run: %d, %v", store.creates, err)
	}
	event.Target.UID = "changed"
	if err := service.Consume(ctx, event); !errors.Is(err, ErrIdentityCollision) {
		t.Fatalf("conflicting replay matched existing run: %v", err)
	}
}

func TestRunbookResumesFromPersistedStepAndKeepsBusinessUnknown(t *testing.T) {
	ctx := context.Background()
	store, reader, event := fixture()
	service := New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	if err := service.Consume(ctx, event); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil {
		t.Fatal(err)
	}
	if store.run.Status.NextStep != 1 || store.run.Status.Phase != api.RunbookRunning {
		t.Fatalf("inspection was not checkpointed: %#v", store.run.Status)
	}

	service = New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil {
		t.Fatal(err)
	}
	status := store.run.Status
	if status.Phase != api.RunbookSucceeded || status.BusinessVerification != api.TargetUnknown ||
		len(status.Results) != 2 || reader.reads != 2 {
		t.Fatalf("unexpected completed run: %#v, reads %d", status, reader.reads)
	}
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil || reader.reads != 2 {
		t.Fatalf("terminal run repeated reads: %d, %v", reader.reads, err)
	}
}

func TestRunbookWaitsThenFailsClosedWhenPolicyRevoked(t *testing.T) {
	ctx := context.Background()
	store, reader, event := fixture()
	reader.observation = api.RunbookObservation{State: api.TargetUnknown, Reason: "GenerationPending"}
	service := New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	if err := service.Consume(ctx, event); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil {
			t.Fatal(err)
		}
	}
	if store.run.Status.Phase != api.RunbookWaitingObservation || store.run.Status.NextAttemptAt == nil {
		t.Fatalf("missing persisted retry schedule: %#v", store.run.Status)
	}
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil || reader.reads != 2 {
		t.Fatalf("read before scheduled retry: %d, %v", reader.reads, err)
	}
	store.policy = nil
	store.now = store.run.Status.NextAttemptAt.Time
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil || reader.reads != 2 ||
		store.run.Status.Phase != api.RunbookManualReview || store.run.Status.Reason != "AuthorizationRevoked" {
		t.Fatalf("revoked execution was not stopped: %#v, reads %d, %v", store.run.Status, reader.reads, err)
	}
}

func fixture() (*memoryStore, *memoryReader, api.EventEnvelope) {
	now := time.Date(2026, 11, 30, 2, 0, 0, 0, time.UTC)
	store := &memoryStore{
		now: now,
		policy: &api.ReliabilityPolicy{
			ObjectMeta: metav1.ObjectMeta{Name: api.NamespacePolicyName, Namespace: "workloads", UID: "policy", Generation: 2},
			Spec: api.ReliabilityPolicySpec{Mode: api.PolicyRuleDriven, EventTypes: []string{"risk.detected"},
				Rules: []string{"deployment.single_replica"}, RunbookRef: "inspect"},
		},
		template: &api.Runbook{
			ObjectMeta: metav1.ObjectMeta{Name: "inspect", Namespace: "workloads", UID: "runbook", Generation: 3},
			Spec: api.RunbookSpec{Version: "v1", DeadlineSeconds: 60,
				Steps: []api.RunbookStep{api.InspectTarget, api.VerifyResource}},
		},
	}
	reader := &memoryReader{observation: api.RunbookObservation{
		State: api.TargetReady, Reason: "Ready", ResourceVersion: "31", Generation: 2, ObservedGeneration: 2,
	}}
	event := api.EventEnvelope{
		SpecVersion: "1.0", ID: "evt-1", Source: "source", Type: "risk.detected", Rule: "deployment.single_replica",
		RuleVersion: "v1", Fingerprint: "fingerprint", ObservedAt: metav1.NewTime(now),
		Target: api.TargetRef{Namespace: "workloads", Tenant: "workloads", ClusterID: "cluster-a",
			Kind: "Deployment", APIVersion: "apps/v1", Name: "checkout", UID: "deployment"},
	}
	return store, reader, event
}

type memoryStore struct {
	now            time.Time
	policy         *api.ReliabilityPolicy
	template       *api.Runbook
	run            *api.RunbookRun
	creates        int
	afterCreateErr error
}

func (s *memoryStore) GetPolicy(context.Context, string) (*api.ReliabilityPolicy, error) {
	return s.policy.DeepCopy(), nil
}

func (s *memoryStore) GetTemplate(context.Context, string, string) (*api.Runbook, error) {
	return s.template.DeepCopy(), nil
}

func (s *memoryStore) GetRun(context.Context, string, string) (*api.RunbookRun, error) {
	return s.run.DeepCopy(), nil
}

func (s *memoryStore) CreateRun(_ context.Context, run *api.RunbookRun) error {
	s.creates++
	run = run.DeepCopy()
	run.CreationTimestamp = metav1.NewTime(s.now)
	run.Generation = 1
	run.UID = "persisted-run"
	s.run = run
	return s.afterCreateErr
}

func (s *memoryStore) UpdateRunStatus(_ context.Context, run *api.RunbookRun) error {
	s.run = run.DeepCopy()
	return nil
}

type memoryReader struct {
	observation api.RunbookObservation
	reads       int
}

func (r *memoryReader) ObserveTarget(context.Context, api.TargetRef) (api.RunbookObservation, error) {
	r.reads++
	return r.observation, nil
}

func TestExpiredRunNeverReadsTarget(t *testing.T) {
	ctx := context.Background()
	store, reader, event := fixture()
	service := New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	if err := service.Consume(ctx, event); err != nil {
		t.Fatal(err)
	}
	store.now = store.now.Add(time.Minute)
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); err != nil || reader.reads != 0 ||
		store.run.Status.Phase != api.RunbookFailed || store.run.Status.Reason != "DeadlineExceeded" {
		t.Fatalf("expired run attempted work: %#v, reads %d, %v", store.run.Status, reader.reads, err)
	}
}

func TestRunCreationSurvivesLostResponse(t *testing.T) {
	ctx := context.Background()
	store, reader, event := fixture()
	service := New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	lost := errors.New("creation response lost")
	store.afterCreateErr = lost
	if err := service.Consume(ctx, event); !errors.Is(err, lost) {
		t.Fatalf("creation response error was hidden: %v", err)
	}
	store.policy = nil
	if err := service.Consume(ctx, event); err != nil || store.creates != 1 {
		t.Fatalf("retry did not deduplicate persisted RunbookRun: creates %d, %v", store.creates, err)
	}
}
