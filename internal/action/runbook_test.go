package action_test

import (
	"context"
	"strings"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRunbookWriteChecksBindingAndIndependentApproval(t *testing.T) {
	for _, scenario := range []struct {
		name       string
		revoke     bool
		wantPhase  string
		wantReason string
		wantWrites int32
	}{
		{name: "approved", wantPhase: "Applied", wantReason: "ScaleAccepted", wantWrites: 1},
		{name: "policy revoked after checkpoint", revoke: true, wantPhase: "Rejected", wantReason: "RunbookAuthorizationRevoked"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, now := t.Context(), time.Now().UTC().Truncate(time.Second)
			run, template, rule := linkedRunbook(now)
			request := action.RunbookRequest(run, api.RunbookPrimaryAction, "10")
			request.UID, request.CreationTimestamp = "linked-action", metav1.NewTime(now)
			run.Status.Action = &api.RunbookActionStatus{Name: request.Name, ExpectedResourceVersion: "10"}
			_, grant, policy := actionObjects(now, "placeholder", "10")
			grant.Name, grant.Spec.RequestUID = request.Name, request.UID
			var err error
			grant.Spec.RequestDigest, err = action.Digest(request)
			if err != nil {
				t.Fatal(err)
			}
			kube := newTestStore(t, run, template, rule, request, policy)
			actionStore := kubernetes.ActionStore{Reader: kube, Writer: kube}
			store := checkpointStore{Store: actionStore, afterCheckpoint: func(ctx context.Context) error {
				if scenario.revoke {
					return kube.Delete(ctx, rule)
				}
				return nil
			}}
			target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
			service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}},
				store, action.Clients{Scale: target, Runbooks: kubernetes.RunbookStore{Reader: kube}}, func() time.Time { return now })
			reconcile := func() {
				t.Helper()
				if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
					t.Fatal(err)
				}
			}
			if err := kube.Create(ctx, grant); err != nil {
				t.Fatal(err)
			}
			reconcile()
			if target.dryRun.Load() != 0 || target.live.Load() != 0 {
				t.Fatal("executor used the request before durable UID binding")
			}
			run.Status.Action.UID = request.UID
			if err := kube.Status().Update(ctx, run); err != nil {
				t.Fatal(err)
			}
			if err := kube.Delete(ctx, grant); err != nil {
				t.Fatal(err)
			}
			reconcile()
			if target.dryRun.Load() != 0 || target.live.Load() != 0 {
				t.Fatal("executor bypassed independent approval")
			}
			grant.ResourceVersion = ""
			if err := kube.Create(ctx, grant); err != nil {
				t.Fatal(err)
			}
			reconcile()
			record, err := store.Request(ctx, request.Namespace, request.Name)
			if err != nil || record.Status.Phase != scenario.wantPhase || record.Status.Reason != scenario.wantReason ||
				target.live.Load() != scenario.wantWrites {
				t.Fatalf("unexpected action outcome %+v, writes %d, error %v", record, target.live.Load(), err)
			}
		})
	}
}

func linkedRunbook(now time.Time) (*api.RunbookRun, *api.Runbook, *api.ReliabilityPolicy) {
	template := &api.Runbook{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "remediate", UID: "template", Generation: 1},
		Spec: api.RunbookSpec{Version: "v1", DeadlineSeconds: 1200, Steps: []api.RunbookStep{api.InspectTarget, api.ExecuteAction},
			Remediation: &api.RunbookActionPlan{TargetName: "app", Replicas: 3}},
	}
	policy := &api.ReliabilityPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: api.NamespacePolicyName, UID: "rule", Generation: 1},
		Spec: api.ReliabilityPolicySpec{Mode: api.PolicyRuleDriven, RunbookRef: template.Name,
			EventTypes: []string{api.RiskDetected}, Rules: []string{"deployment.single_replica"}},
	}
	run := &api.RunbookRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: template.Namespace, Name: "run-test", UID: "run-uid", CreationTimestamp: metav1.NewTime(now)},
		Spec: api.RunbookRunSpec{
			EventType: api.RiskDetected, Rule: policy.Spec.Rules[0],
			Target: api.TargetRef{Tenant: "workloads", Namespace: "workloads", ClusterID: "local", Name: "app", UID: "target-uid", Kind: "Deployment", APIVersion: "apps/v1"},
			Policy: api.RunbookObjectVersion{Name: policy.Name, UID: policy.UID, Generation: policy.Generation},
			Template: api.RunbookTemplateVersion{
				RunbookObjectVersion: api.RunbookObjectVersion{Name: template.Name, UID: template.UID, Generation: template.Generation},
				Version:              template.Spec.Version,
			},
			Steps: template.Spec.Steps, DeadlineSeconds: template.Spec.DeadlineSeconds, Remediation: template.Spec.Remediation,
		},
		Status: api.RunbookRunStatus{Phase: api.RunbookWaitingApproval, NextStep: 1,
			Results: []api.RunbookStepResult{{Step: api.InspectTarget}}},
	}
	return run, template, policy
}

func TestCompensationRequiresBoundPrimaryAndUnchangedTemplate(t *testing.T) {
	for _, scenario := range []struct {
		name, outcome, liveDigest, wantPhase, wantReason string
		writes                                           int
		epoch                                            int64
	}{
		{name: "approved compensation", outcome: "NotRecovered", liveDigest: "a", wantPhase: "Applied", wantReason: "RollbackAccepted", writes: 1, epoch: 1},
		{name: "insufficient business evidence", outcome: "Unknown", liveDigest: "a", wantPhase: "Rejected", wantReason: "InvalidRunbookBinding", epoch: 1},
		{name: "rollout changed", outcome: "NotRecovered", liveDigest: "c", wantPhase: "Rejected", wantReason: "RunbookTemplateChanged", epoch: 1},
		{name: "pre-convergence evidence", outcome: "NotRecovered", liveDigest: "a", wantPhase: "Rejected", wantReason: "InvalidRunbookBinding", epoch: 1},
		{name: "another action intervened", outcome: "NotRecovered", liveDigest: "a", wantPhase: "Rejected", wantReason: "InvalidRunbookBinding", epoch: 2},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx, now := t.Context(), time.Now().UTC().Truncate(time.Second)
			run, template, rule := linkedRunbook(now)
			plan := template.Spec.Remediation
			plan.Replicas = 0
			plan.Rollback = &api.RollbackIntent{ReplicaSetName: "app-old", ReplicaSetUID: "old",
				Revision: 1, TemplateDigest: strings.Repeat("a", 64)}
			plan.Compensation = &api.RollbackIntent{ReplicaSetName: "app-original", ReplicaSetUID: "original",
				Revision: 2, TemplateDigest: strings.Repeat("b", 64)}
			primary := action.RunbookRequest(run, api.RunbookPrimaryAction, "10")
			primary.UID = "primary"
			primary.Status = nonRecoveryActionStatus(now, scenario.outcome)
			if scenario.name == "pre-convergence evidence" {
				primary.Status.BusinessEvidence.PostAction.Start = metav1.NewMicroTime(primary.Status.ResourceVerifiedAt.Add(-time.Minute))
			}
			run.Status.Action = &api.RunbookActionStatus{Name: primary.Name, UID: primary.UID, ExpectedResourceVersion: "10"}
			request := action.RunbookRequest(run, api.RunbookCompensation, "11")
			request.UID, request.CreationTimestamp = "compensation", metav1.NewTime(now)
			run.Status.Compensation = &api.RunbookActionStatus{Name: request.Name, UID: request.UID, ExpectedResourceVersion: "11"}
			_, grant, policy := actionObjects(now, "placeholder", "11")
			policy.Spec.RollbackTargets = []api.RollbackTargetPolicy{{TargetName: "app", TemplateDigest: plan.Compensation.TemplateDigest}}
			digest, err := action.Digest(request)
			if err != nil {
				t.Fatal(err)
			}
			grant.Name, grant.Spec.RequestUID, grant.Spec.RequestDigest = request.Name, request.UID, digest
			claim := &api.ScaleClaim{
				ObjectMeta: metav1.ObjectMeta{Namespace: request.Namespace, Name: action.ClaimName(request.Namespace, request.Spec.ClusterID, request.Spec.TargetUID), UID: "claim"},
				Spec:       api.ScaleClaimSpec{ClusterID: request.Spec.ClusterID, TargetName: request.Spec.TargetName, TargetUID: request.Spec.TargetUID},
				Status:     api.ScaleClaimStatus{Epoch: scenario.epoch},
			}
			kube := newTestStore(t, run, template, rule, primary, request, grant, policy, claim)
			store := kubernetes.ActionStore{Reader: kube, Writer: kube}
			target := &testRollback{result: action.Target{UID: "target-uid", ResourceVersion: "11", Replicas: 2,
				TemplateDigest: strings.Repeat(scenario.liveDigest, 64)}}
			service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}, RollbackTargets: []string{"app"}},
				store, action.Clients{Rollback: target, Runbooks: kubernetes.RunbookStore{Reader: kube}}, func() time.Time { return now })
			if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
				t.Fatal(err)
			}
			record, err := store.Request(ctx, request.Namespace, request.Name)
			if err != nil || record.Status.Phase != scenario.wantPhase || record.Status.Reason != scenario.wantReason || target.live != scenario.writes {
				t.Fatalf("unexpected compensation result %+v, writes %d, error %v", record.Status, target.live, err)
			}
		})
	}
}

func TestLinkedBusinessVerificationStartsAfterRollout(t *testing.T) {
	ctx := t.Context()
	started := time.Now().UTC().Truncate(time.Second)
	now := started.Add(5 * time.Minute)
	run, _, _ := linkedRunbook(started)
	request := action.RunbookRequest(run, api.RunbookPrimaryAction, "10")
	stamp := metav1.NewTime(started)
	request.UID = "primary"
	request.Status = api.ActionRequestStatus{
		Phase: "Applied", ApplyStartedAt: &stamp, FinishedAt: &stamp, ResourceVerification: "Pending", BusinessVerification: "Pending",
		BusinessPolicy: &api.BusinessSLIPolicy{WindowSeconds: 60, MinRequests: 100, MaxErrorRateBPS: 100, MaxP95Millis: 100},
	}
	kube := newTestStore(t, request)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	target := &testTarget{verifyUnavailable: true}
	service := action.New(action.Config{Namespace: request.Namespace, ClusterID: request.Spec.ClusterID}, store,
		action.Clients{Scale: target, BusinessSLI: &businessSource{actionStart: started}}, func() time.Time { return now })
	reconcile := func() *api.ActionRequest {
		t.Helper()
		if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
			t.Fatal(err)
		}
		record, err := store.Request(ctx, request.Namespace, request.Name)
		if err != nil {
			t.Fatal(err)
		}
		return record
	}
	if record := reconcile(); record.Status.BusinessVerification != "Pending" || record.Status.BusinessEvidence != nil {
		t.Fatalf("reviewed business evidence before rollout verification: %+v", record.Status)
	}
	converged := now
	target.verifyUnavailable = false
	if record := reconcile(); record.Status.BusinessVerification != "Pending" || record.Status.ResourceVerification != "Verified" {
		t.Fatalf("resource verification did not open a fresh business window: %+v", record.Status)
	}
	now = now.Add(2 * time.Minute)
	record := reconcile()
	if record.Status.BusinessVerification != "Recovered" || record.Status.BusinessEvidence == nil ||
		!record.Status.BusinessEvidence.PostAction.Start.After(converged) {
		t.Fatalf("recovery used evidence from before rollout convergence: %+v", record.Status)
	}
}

func nonRecoveryActionStatus(now time.Time, outcome string) api.ActionRequestStatus {
	applied := metav1.NewTime(now.Add(-15 * time.Minute))
	converged := metav1.NewTime(now.Add(-5 * time.Minute))
	return api.ActionRequestStatus{
		Phase: "Applied", ResourceVerification: "Verified", BusinessVerification: outcome, Epoch: 1, ClaimUID: "claim",
		ApplyStartedAt: &applied, FinishedAt: &applied, ResourceVerifiedAt: &converged,
		BusinessPolicy: &api.BusinessSLIPolicy{WindowSeconds: 60, MinRequests: 100, MaxErrorRateBPS: 100, MaxP95Millis: 100},
		BusinessEvidence: &api.BusinessSLIEvidence{
			Baseline: &api.SLIWindow{Start: metav1.NewMicroTime(applied.Add(-time.Minute)), End: metav1.NewMicroTime(applied.Time), Requests: 300, P95Millis: 60},
			PostAction: &api.SLIWindow{Start: metav1.NewMicroTime(converged.Add(time.Second)), End: metav1.NewMicroTime(converged.Add(61 * time.Second)),
				Requests: 300, P95Millis: 60, ErrorRateBPS: 1000},
		},
	}
}
