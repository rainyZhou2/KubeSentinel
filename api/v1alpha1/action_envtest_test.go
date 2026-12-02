package v1alpha1

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestEnvironmentActionRecoveryAdmission(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run Kubernetes integration")
	}
	environment := &envtest.Environment{
		BinaryAssetsDirectory: assets,
		CRDDirectoryPaths:     []string{"../../charts/kubeoperator/crds"},
	}
	config, err := environment.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := environment.Stop(); err != nil {
			t.Error(err)
		}
	})
	scheme := runtime.NewScheme()
	if err := AddActionToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := AddRunbookToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	writer, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	assertInvalid := func(err error) {
		t.Helper()
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected invalid object, got %v", err)
		}
	}
	expires := metav1.NewTime(time.Now().UTC().Add(time.Hour))
	t.Run("runbook contracts", func(t *testing.T) { testRunbookActionAdmission(t, ctx, writer, expires) })
	digest := strings.Repeat("a", 64)
	policy := &ScalePolicy{
		ObjectMeta: metav1.ObjectMeta{Name: ScalePolicyName, Namespace: "default"},
		Spec: ScalePolicySpec{
			ClusterID: "cluster", AllowedTargets: []string{"backend"}, MaxReplicas: 3, MaxIncrease: 2, Enabled: true,
			RollbackTargets: []RollbackTargetPolicy{{TargetName: "backend", TemplateDigest: digest}},
			BusinessSLI:     &BusinessSLIPolicy{WindowSeconds: 61, MinRequests: 1, MaxP95Millis: 100},
		},
	}
	assertInvalid(writer.Create(ctx, policy))
	policy.Spec.BusinessSLI.WindowSeconds = 60
	if err := writer.Create(ctx, policy); err != nil {
		t.Fatal(err)
	}
	legacyRequest := &ActionRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "scale-action", Namespace: "default"},
		Spec: ActionRequestSpec{
			ClusterID: "cluster", TargetName: "backend", TargetUID: "target-uid", ExpectedResourceVersion: "12",
			IdempotencyKey: "scale-key", ExpiresAt: expires,
		},
	}
	assertInvalid(writer.Create(ctx, legacyRequest))
	legacyRequest.Spec.Replicas = 2
	if err := writer.Create(ctx, legacyRequest); err != nil {
		t.Fatal(err)
	}
	request := &ActionRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "rollback-action", Namespace: "default"},
		Spec: ActionRequestSpec{
			ClusterID: "cluster", TargetName: "backend", TargetUID: "target-uid", ExpectedResourceVersion: "12",
			IdempotencyKey: "rollback-key", ExpiresAt: expires, Replicas: 2, Operation: OperationRollback,
			Rollback: &RollbackIntent{ReplicaSetName: "backend-old", ReplicaSetUID: "rs-uid", Revision: 1, TemplateDigest: digest},
		},
	}
	assertInvalid(writer.Create(ctx, request))
	request.Spec.Replicas = 0
	if err := writer.Create(ctx, request); err != nil {
		t.Fatal(err)
	}
	registered := &ActionRequest{}
	if err := writer.Get(ctx, client.ObjectKeyFromObject(request), registered); err != nil {
		t.Fatal(err)
	}
	if registered.Spec.Rollback == nil || *registered.Spec.Rollback != *request.Spec.Rollback {
		t.Fatalf("rollback intent was not preserved: %#v", registered.Spec.Rollback)
	}
	resolution := &ActionResolution{
		ObjectMeta: metav1.ObjectMeta{Name: request.Name, Namespace: request.Namespace},
		Spec: ActionResolutionSpec{
			RequestUID: request.UID, RequestDigest: digest, PolicyUID: policy.UID, PolicyGeneration: policy.Generation,
			ClaimUID: "claim-uid", Epoch: 1, ObservedResourceVersion: "13", AuditReference: "INC-123", ExpiresAt: expires,
		},
	}
	if err := writer.Create(ctx, resolution); err != nil {
		t.Fatal(err)
	}
	modified := resolution.DeepCopy()
	modified.Spec.AuditReference = "INC-124"
	assertInvalid(writer.Update(ctx, modified))
	request.Status.Resolution = &ActionResolutionRecord{
		ResolutionUID: resolution.UID, ClaimUID: resolution.Spec.ClaimUID, Epoch: resolution.Spec.Epoch,
		ObservedResourceVersion: resolution.Spec.ObservedResourceVersion, AuditReference: resolution.Spec.AuditReference,
		ResolvedAt: metav1.Now(),
	}
	request.Status.BusinessPolicy = policy.Spec.BusinessSLI
	baselineEnd := metav1.Now()
	request.Status.BusinessEvidence = &BusinessSLIEvidence{
		Baseline: &SLIWindow{Start: metav1.NewMicroTime(baselineEnd.Add(-time.Minute)), End: metav1.NewMicroTime(baselineEnd.Time), Requests: 10, P95Millis: 90},
	}
	if err := writer.Status().Update(ctx, request); err != nil {
		t.Fatal(err)
	}
	if err := writer.Get(ctx, client.ObjectKeyFromObject(request), registered); err != nil {
		t.Fatal(err)
	}
	if registered.Status.Resolution == nil || registered.Status.Resolution.ResolutionUID != resolution.UID ||
		registered.Status.BusinessPolicy == nil || registered.Status.BusinessPolicy.WindowSeconds != 60 ||
		registered.Status.BusinessEvidence == nil || registered.Status.BusinessEvidence.Baseline == nil ||
		registered.Status.BusinessEvidence.Baseline.Requests != 10 {
		t.Fatalf("recovery status was not preserved: %#v", registered.Status)
	}
}

func testRunbookActionAdmission(t *testing.T, ctx context.Context, kube client.Client, expires metav1.Time) {
	t.Helper()
	template := &Runbook{
		ObjectMeta: metav1.ObjectMeta{Name: "remediation", Namespace: "default"},
		Spec:       RunbookSpec{Version: "v1", DeadlineSeconds: 1200, Steps: []RunbookStep{InspectTarget, ExecuteAction}},
	}
	requireInvalid := func(err error) {
		t.Helper()
		if !apierrors.IsInvalid(err) {
			t.Fatalf("expected admission rejection, got %v", err)
		}
	}
	requireInvalid(kube.Create(ctx, template))
	template.Spec.Remediation = &RunbookActionPlan{TargetName: "backend", Replicas: 2}
	if err := kube.Create(ctx, template); err != nil {
		t.Fatal(err)
	}
	run := &RunbookRun{
		ObjectMeta: metav1.ObjectMeta{Name: "run-" + strings.Repeat("a", 40), Namespace: template.Namespace},
		Spec: RunbookRunSpec{
			EventID: "event", EventSource: "namespace-report", EventType: RiskDetected, EventFingerprint: "fingerprint",
			Rule: "deployment.single_replica", RuleVersion: "v1", EventObservedAt: metav1.Now(),
			Target: TargetRef{Tenant: "default", Namespace: "default", ClusterID: "cluster", APIVersion: "apps/v1", Kind: "Deployment", Name: "backend", UID: "target"},
			Policy: RunbookObjectVersion{Name: NamespacePolicyName, UID: "policy", Generation: 1},
			Template: RunbookTemplateVersion{
				RunbookObjectVersion: RunbookObjectVersion{Name: template.Name, UID: template.UID, Generation: template.Generation},
				Version:              template.Spec.Version, Hash: strings.Repeat("a", 64),
			},
			DeadlineSeconds: template.Spec.DeadlineSeconds, Steps: template.Spec.Steps, Remediation: template.Spec.Remediation,
		},
	}
	if err := kube.Create(ctx, run); err != nil {
		t.Fatal(err)
	}
	request := &ActionRequest{
		ObjectMeta: metav1.ObjectMeta{Name: "runact-" + strings.Repeat("b", 56), Namespace: run.Namespace},
		Spec: ActionRequestSpec{
			ClusterID: "cluster", TargetName: "backend", TargetUID: "target", ExpectedResourceVersion: "1",
			Replicas: 2, IdempotencyKey: "run-request", ExpiresAt: expires, DryRun: true,
			Runbook: &RunbookActionRef{Name: run.Name, UID: run.UID, Slot: RunbookPrimaryAction},
		},
	}
	requireInvalid(kube.Create(ctx, request))
	request.Spec.DryRun = false
	if err := kube.Create(ctx, request); err != nil {
		t.Fatal(err)
	}
	if request.Spec.Runbook == nil || request.Spec.Runbook.UID != run.UID {
		t.Fatalf("runbook origin was not persisted: %+v", request.Spec)
	}
	run.Status.Phase = RunbookWaitingApproval
	run.Status.Action = &RunbookActionStatus{Name: request.Name, ExpectedResourceVersion: "1"}
	if err := kube.Status().Update(ctx, run); err != nil {
		t.Fatal(err)
	}
	run.Status.Action.UID = request.UID
	if err := kube.Status().Update(ctx, run); err != nil {
		t.Fatal(err)
	}
	modified := run.DeepCopy()
	modified.Status.Action.UID = "replacement"
	requireInvalid(kube.Status().Update(ctx, modified))
	modified = run.DeepCopy()
	modified.Status.Action = nil
	requireInvalid(kube.Status().Update(ctx, modified))
}
