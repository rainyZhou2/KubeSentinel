package action_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type testRollback struct {
	result  action.Target
	live    int
	prepare func(context.Context) error
}

func (r *testRollback) Inspect(context.Context, string, string, api.RollbackIntent) (action.Target, error) {
	return r.result, nil
}

func (r *testRollback) Update(ctx context.Context, _, _ string, _ action.Target, _ api.RollbackIntent, dryRun bool, beforeWrite func(context.Context) error) error {
	if !dryRun && r.prepare != nil {
		if err := r.prepare(ctx); err != nil {
			return err
		}
	}
	if beforeWrite != nil {
		if err := beforeWrite(ctx); err != nil {
			return err
		}
	}
	if !dryRun {
		r.live++
	}
	return nil
}

func TestRollbackRechecksApprovalAfterPreparingWrite(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "rollback", "10")
	digest := strings.Repeat("a", 64)
	request.Spec.Operation, request.Spec.Replicas = api.OperationRollback, 0
	request.Spec.Rollback = &api.RollbackIntent{ReplicaSetName: "app-old", ReplicaSetUID: "old", Revision: 1, TemplateDigest: digest}
	policy.Spec.RollbackTargets = []api.RollbackTargetPolicy{{TargetName: "app", TemplateDigest: digest}}
	var err error
	grant.Spec.RequestDigest, err = action.Digest(request)
	if err != nil {
		t.Fatal(err)
	}
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	rollback := &testRollback{result: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 2},
		prepare: func(ctx context.Context) error { return kube.Delete(ctx, grant) }}
	service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}, RollbackTargets: []string{"app"}},
		store, action.Clients{Rollback: rollback}, func() time.Time { return now })
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record, err := store.Request(ctx, request.Namespace, request.Name)
	if err != nil || record.Status.Phase != "Rejected" || record.Status.Reason != "ApprovalMissing" || rollback.live != 0 {
		t.Fatalf("revoked rollback: record=%+v writes=%d error=%v", record, rollback.live, err)
	}
}

func (r *testRollback) Verify(context.Context, string, string, types.UID, api.RollbackIntent) (bool, error) {
	return true, nil
}

func TestRollbackSharesUncertainScaleConflictDomain(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	first, firstGrant, policy := actionObjects(now, "scale", "10")
	next, nextGrant, _ := actionObjects(now, "rollback", "11")
	digest := strings.Repeat("a", 64)
	next.Spec.Operation, next.Spec.Replicas = api.OperationRollback, 0
	next.Spec.Rollback = &api.RollbackIntent{ReplicaSetName: "app-old", ReplicaSetUID: "old", Revision: 1, TemplateDigest: digest}
	policy.Spec.RollbackTargets = []api.RollbackTargetPolicy{{TargetName: "app", TemplateDigest: digest}}
	var err error
	nextGrant.Spec.RequestDigest, err = action.Digest(next)
	if err != nil {
		t.Fatal(err)
	}
	kube := newTestStore(t, first, firstGrant, policy, next, nextGrant)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	scale := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	scale.onWrite = func(context.Context) error { return errors.New("lost response") }
	rollback := &testRollback{result: action.Target{UID: "target-uid", ResourceVersion: "11", Replicas: 1}}
	service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}, RollbackTargets: []string{"app"}},
		store, action.Clients{Scale: scale, Rollback: rollback}, func() time.Time { return now })
	if _, err := service.Reconcile(ctx, first.Namespace, first.Name); err == nil {
		t.Fatal("expected uncertain scale response")
	}
	if after, err := service.Reconcile(ctx, next.Namespace, next.Name); err != nil || after <= 0 {
		t.Fatalf("rollback behind scale: after=%s error=%v", after, err)
	}
	if rollback.live != 0 {
		t.Fatalf("rollback ran %d time(s) despite uncertain scale", rollback.live)
	}
}

type businessSource struct {
	actionStart time.Time
	unavailable bool
}

func (b *businessSource) Observe(_ context.Context, ns, target string, uid types.UID, start, end time.Time) (*api.SLIWindow, error) {
	if b.unavailable {
		return nil, errors.New("telemetry unavailable")
	}
	if ns != "workloads" || target != "app" || uid != "target-uid" {
		return nil, errors.New("unexpected SLI target")
	}
	result := &api.SLIWindow{Start: metav1.NewMicroTime(start), End: metav1.NewMicroTime(end), Requests: 300, P95Millis: 60}
	if !end.After(b.actionStart) {
		result.ErrorRateBPS = 1000
	}
	return result, nil
}

func TestBusinessVerificationPersistsIndependentlyAfterResourceVerification(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "sli", "10")
	policy.Spec.BusinessSLI = &api.BusinessSLIPolicy{WindowSeconds: 60, MinRequests: 100, MaxErrorRateBPS: 100, MaxP95Millis: 100}
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	source := &businessSource{actionStart: now, unavailable: true}
	service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}},
		store, action.Clients{Scale: target, BusinessSLI: source}, func() time.Time { return now })
	for range 2 {
		if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
			t.Fatal(err)
		}
	}
	assert := func(expected string) *api.ActionRequest {
		t.Helper()
		record, err := store.Request(ctx, request.Namespace, request.Name)
		if err != nil || record.Status.ResourceVerification != "Verified" || record.Status.BusinessVerification != expected {
			t.Fatalf("expected business %q, got %+v, error %v", expected, record, err)
		}
		return record
	}
	assert("Pending")
	now = now.Add(110 * time.Second)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err == nil {
		t.Fatal("expected telemetry outage")
	}
	assert("Pending")
	source.unavailable = false
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record := assert("Recovered")
	if record.Status.BusinessEvidence == nil || record.Status.BusinessEvidence.Baseline == nil ||
		record.Status.BusinessEvidence.PostAction == nil || target.live.Load() != 1 {
		t.Fatalf("evidence = %+v, live writes = %d", record.Status.BusinessEvidence, target.live.Load())
	}
}

func TestInsufficientBusinessSLIExpiresUnknownAfterVerifiedRollout(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "absent-sli", "10")
	policy.Spec.BusinessSLI = &api.BusinessSLIPolicy{WindowSeconds: 60, MinRequests: 500, MaxErrorRateBPS: 100, MaxP95Millis: 100}
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	source := &businessSource{actionStart: now}
	service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}},
		store, action.Clients{Scale: target, BusinessSLI: source}, func() time.Time { return now })
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	now = now.Add(4 * time.Minute)
	if after, err := service.Reconcile(ctx, request.Namespace, request.Name); after != 0 || err != nil {
		t.Fatalf("incomplete evidence requeue=%s error=%v", after, err)
	}
	record, err := store.Request(ctx, request.Namespace, request.Name)
	if err != nil || record.Status.ResourceVerification != "Verified" || record.Status.BusinessVerification != "Unknown" ||
		record.Status.BusinessEvidence != nil || target.live.Load() != 1 {
		t.Fatalf("insufficient evidence configured minimum: record=%+v writes=%d error=%v", record, target.live.Load(), err)
	}
}
