package runbook

import (
	"context"
	"encoding/json"
	"errors"
	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"strings"
	"testing"
	"time"
)

func TestConsumesScopedRemediationTemplate(t *testing.T) {
	store, reader, event := fixture()
	err := json.Unmarshal([]byte(`{"version":"v2","deadlineSeconds":1200,"steps":["InspectTarget","ExecuteAction"],"remediation":{"targetName":"checkout","replicas":3}}`), &store.template.Spec)
	if err != nil {
		t.Fatal(err)
	}
	service := New("workloads", "cluster-a", store, reader, func() time.Time { return store.now })
	if err := service.Consume(context.Background(), event); err != nil {
		t.Fatalf("valid remediation template was not accepted: %v", err)
	}
	if store.run == nil || store.run.Spec.Template.Version != "v2" {
		t.Fatalf("remediation was not pinned: %+v", store.run)
	}
}

func TestActionSubmissionSurvivesLostResponse(t *testing.T) {
	store, reader, event, actions := remediationFixture()
	ctx := context.Background()
	start := func() *Service {
		return NewWithActions("workloads", "cluster-a", store, reader, actions, func() time.Time { return store.now })
	}
	service := start()
	if err := service.Consume(ctx, event); err != nil {
		t.Fatal(err)
	}
	reconcileRun(t, service, store, 2)
	checkpoint := store.run.Status.Action
	if checkpoint == nil || checkpoint.ExpectedResourceVersion != "31" || actions.creates != 0 {
		t.Fatalf("intent must be durably recorded before create: %+v, %d creates", checkpoint, actions.creates)
	}
	actions.createErr = errors.New("create response lost")
	if _, err := service.Reconcile(ctx, "workloads", store.run.Name); !errors.Is(err, actions.createErr) {
		t.Fatalf("lost response was not reported: %v", err)
	}
	reader.observation.ResourceVersion = "32"
	reconcileRun(t, start(), store, 2)
	request := actions.requests[checkpoint.Name]
	if store.run.Status.Phase != api.RunbookWaitingApproval || store.run.Status.Action.UID != request.UID ||
		request.Spec.ExpectedResourceVersion != "31" || actions.creates != 1 {
		t.Fatalf("restart did not adopt the original request: %+v and %+v", store.run.Status, request)
	}

	request.Status = api.ActionRequestStatus{Phase: "Applied", ResourceVerification: "Verified", BusinessVerification: "Pending"}
	reconcileRun(t, start(), store, 1)
	if store.run.Status.Phase != api.RunbookWaitingVerification {
		t.Fatalf("resource readiness ended the run before business evidence: %+v", store.run.Status)
	}
	request.Status.BusinessVerification = "Recovered"
	reconcileRun(t, start(), store, 1)
	if store.run.Status.Phase != api.RunbookSucceeded || store.run.Status.BusinessVerification != "Recovered" ||
		store.run.Status.NextStep != 2 || len(store.run.Status.Results) != 2 {
		t.Fatalf("recovery was not checkpointed: %+v", store.run.Status)
	}
}

func TestRunbookDoesNotReplaceBoundRequest(t *testing.T) {
	store, reader, event, actions := remediationFixture()
	service := NewWithActions("workloads", "cluster-a", store, reader, actions, func() time.Time { return store.now })
	if err := service.Consume(context.Background(), event); err != nil {
		t.Fatal(err)
	}
	reconcileRun(t, service, store, 4)
	delete(actions.requests, store.run.Status.Action.Name)
	reconcileRun(t, service, store, 2)
	if store.run.Status.Phase != api.RunbookManualReview || actions.creates != 1 {
		t.Fatalf("a lost bound request was recreated: phase %s, creates %d", store.run.Status.Phase, actions.creates)
	}
}

func TestRunbookContinuesWithBoundedCompensation(t *testing.T) {
	for _, business := range []string{"Unknown", "NotRecovered"} {
		t.Run(business, func(t *testing.T) {
			store, reader, event, actions := remediationFixture()
			store.template.Spec.Remediation.Replicas = 0
			store.template.Spec.Remediation.Rollback = &api.RollbackIntent{ReplicaSetName: "checkout-old", ReplicaSetUID: "old",
				Revision: 1, TemplateDigest: strings.Repeat("a", 64)}
			store.template.Spec.Remediation.Compensation = &api.RollbackIntent{ReplicaSetName: "checkout-new", ReplicaSetUID: "new",
				Revision: 2, TemplateDigest: strings.Repeat("b", 64)}
			service := NewWithActions("workloads", "cluster-a", store, reader, actions, func() time.Time { return store.now })
			if err := service.Consume(context.Background(), event); err != nil {
				t.Fatal(err)
			}
			reconcileRun(t, service, store, 4)
			primary := actions.requests[store.run.Status.Action.Name]
			applied := metav1.NewTime(store.now.Add(-15 * time.Minute))
			converged := metav1.NewTime(store.now.Add(-5 * time.Minute))
			primary.Status = api.ActionRequestStatus{
				Phase: "Applied", ResourceVerification: "Verified", BusinessVerification: business,
				ApplyStartedAt: &applied, FinishedAt: &applied, ResourceVerifiedAt: &converged,
				BusinessPolicy: &api.BusinessSLIPolicy{WindowSeconds: 60, MinRequests: 100, MaxErrorRateBPS: 100, MaxP95Millis: 100},
				BusinessEvidence: &api.BusinessSLIEvidence{
					Baseline: &api.SLIWindow{Start: metav1.NewMicroTime(applied.Add(-time.Minute)), End: metav1.NewMicroTime(applied.Time), Requests: 300, P95Millis: 60},
					PostAction: &api.SLIWindow{Start: metav1.NewMicroTime(converged.Add(time.Second)), End: metav1.NewMicroTime(converged.Add(61 * time.Second)),
						Requests: 300, P95Millis: 60, ErrorRateBPS: 1000},
				},
			}
			reader.observation.ResourceVersion = "41"
			reconcileRun(t, service, store, 3)
			if business == "Unknown" {
				if store.run.Status.Phase != api.RunbookManualReview || actions.creates != 1 {
					t.Fatalf("unknown business evidence caused another action: %+v", store.run.Status)
				}
				return
			}
			checkpoint := store.run.Status.Compensation
			if checkpoint == nil || checkpoint.UID == "" || actions.creates != 2 || store.run.Status.Phase != api.RunbookWaitingApproval {
				t.Fatalf("compensation did not wait for separate approval: %+v", store.run.Status)
			}
			compensation := actions.requests[checkpoint.Name]
			if compensation.Spec.Runbook.Slot != api.RunbookCompensation ||
				compensation.Spec.Runbook.ExpectedTemplateDigest != primary.Spec.Rollback.TemplateDigest ||
				compensation.Spec.ExpectedResourceVersion != "41" || compensation.UID == primary.UID {
				t.Fatalf("compensation was not fenced: %+v", compensation.Spec)
			}
			compensation.Status = api.ActionRequestStatus{Phase: "Applied", ResourceVerification: "Verified", BusinessVerification: "Recovered"}
			reconcileRun(t, service, store, 2)
			if store.run.Status.Phase != api.RunbookCompensated || actions.creates != 2 {
				t.Fatalf("run did not record bounded compensation: %+v", store.run.Status)
			}
		})
	}
}

func reconcileRun(t *testing.T, service *Service, store *memoryStore, count int) {
	t.Helper()
	for range count {
		if _, err := service.Reconcile(context.Background(), "workloads", store.run.Name); err != nil {
			t.Fatal(err)
		}
	}
}

func remediationFixture() (*memoryStore, *memoryReader, api.EventEnvelope, *memoryActions) {
	store, reader, event := fixture()
	store.template.Spec = api.RunbookSpec{Version: "v2", DeadlineSeconds: 1200,
		Steps:       []api.RunbookStep{api.InspectTarget, api.ExecuteAction},
		Remediation: &api.RunbookActionPlan{TargetName: "checkout", Replicas: 3}}
	return store, reader, event, &memoryActions{requests: make(map[string]*api.ActionRequest)}
}

type memoryActions struct {
	requests  map[string]*api.ActionRequest
	creates   int
	createErr error
}

func (s *memoryActions) GetAction(_ context.Context, _, name string) (*api.ActionRequest, error) {
	return s.requests[name].DeepCopy(), nil
}

func (s *memoryActions) CreateAction(_ context.Context, request *api.ActionRequest) error {
	s.creates++
	request = request.DeepCopy()
	request.UID = types.UID("uid-" + request.Name)
	s.requests[request.Name] = request
	return s.createErr
}

func TestRunbookStopsWhenPolicyIsRevokedWhileWaitingForApproval(t *testing.T) {
	store, reader, event, actions := remediationFixture()
	service := NewWithActions("workloads", "cluster-a", store, reader, actions, func() time.Time { return store.now })
	if err := service.Consume(t.Context(), event); err != nil {
		t.Fatal(err)
	}
	reconcileRun(t, service, store, 4)
	actions.requests[store.run.Status.Action.Name].Status = api.ActionRequestStatus{Phase: "Unknown", BusinessVerification: "Unknown"}
	store.policy.Spec.Mode = api.PolicyObserveOnly
	reconcileRun(t, service, store, 2)
	if store.run.Status.Phase != api.RunbookManualReview || store.run.Status.Reason != "AuthorizationRevoked" ||
		store.run.Status.Action.UID == "" || store.run.Status.Action.Phase != "Unknown" || actions.creates != 1 {
		t.Fatalf("the revoked run did not preserve its pending request for review: %+v", store.run.Status)
	}
}
