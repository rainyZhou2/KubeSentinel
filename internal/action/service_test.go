package action_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type testTarget struct {
	live, dryRun      atomic.Int32
	target            action.Target
	onWrite           func(context.Context) error
	verifyUnavailable bool
}

type checkpointStore struct {
	action.Store
	afterCheckpoint func(context.Context) error
}

type claimRaceStore struct {
	action.Store
	onAcquire func(context.Context, *api.ScaleClaim) error
}

func (s claimRaceStore) UpdateClaim(ctx context.Context, claim *api.ScaleClaim) error {
	return s.onAcquire(ctx, claim)
}

func (s checkpointStore) UpdateRequest(ctx context.Context, request *api.ActionRequest) error {
	if err := s.Store.UpdateRequest(ctx, request); err != nil {
		return err
	}
	if request.Status.Phase == "Applying" {
		return s.afterCheckpoint(ctx)
	}
	return nil
}

func (t *testTarget) Inspect(context.Context, string, string) (action.Target, error) {
	return t.target, nil
}

func (t *testTarget) Observe(context.Context, string, string) (action.Target, error) {
	return t.target, nil
}

func (t *testTarget) Verify(context.Context, string, string, types.UID, int32) (bool, error) {
	return !t.verifyUnavailable, nil
}

func (t *testTarget) Update(ctx context.Context, _, _ string, _ action.Target, _ int32, dryRun bool) error {
	if dryRun {
		t.dryRun.Add(1)
		return nil
	}
	t.live.Add(1)
	if t.onWrite != nil {
		return t.onWrite(ctx)
	}
	return nil
}

func actionObjects(now time.Time, key, resourceVersion string) (*api.ActionRequest, *api.ActionApproval, *api.ScalePolicy) {
	request := &api.ActionRequest{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", UID: types.UID("request-" + key), CreationTimestamp: metav1.NewTime(now)},
		Spec: api.ActionRequestSpec{ClusterID: "local", TargetName: "app", TargetUID: "target-uid",
			ExpectedResourceVersion: resourceVersion, Replicas: 3, IdempotencyKey: key, ExpiresAt: metav1.NewTime(now.Add(15 * time.Minute))},
	}
	request.Name = action.RequestName(request.Namespace, request.Spec.ClusterID, key)
	policy := &api.ScalePolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: request.Namespace, Name: api.ScalePolicyName, UID: "policy-uid", Generation: 1},
		Spec:       api.ScalePolicySpec{ClusterID: "local", AllowedTargets: []string{"app"}, MaxReplicas: 5, MaxIncrease: 2, Enabled: true},
	}
	digest, err := action.Digest(request)
	if err != nil {
		panic(err)
	}
	approval := &api.ActionApproval{
		ObjectMeta: metav1.ObjectMeta{Namespace: request.Namespace, Name: request.Name},
		Spec: api.ActionApprovalSpec{RequestUID: request.UID, RequestDigest: digest, PolicyUID: policy.UID,
			PolicyGeneration: policy.Generation, ExpiresAt: metav1.NewTime(now.Add(10 * time.Minute))},
	}
	return request, approval, policy
}

func newTestStore(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := api.AddActionToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := api.AddRunbookToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).
		WithStatusSubresource(&api.ActionRequest{}, &api.ScaleClaim{}, &api.RunbookRun{}).WithObjects(objects...).Build()
}

func TestLostApplyResponseBlocksNewIntentAfterRestart(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	first, grant, policy := actionObjects(now, "first", "10")
	next, nextGrant, _ := actionObjects(now, "next", "11")
	next.Spec.Replicas = 4
	digest, err := action.Digest(next)
	if err != nil {
		t.Fatal(err)
	}
	nextGrant.Spec.RequestDigest = digest
	store := newTestStore(t, first, grant, policy, next, nextGrant)
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	target.onWrite = func(context.Context) error {
		target.target.Replicas, target.target.ResourceVersion = 3, "11"
		return errors.New("response lost")
	}
	config := action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}}
	clock := func() time.Time { return now }
	actionStore := kubernetes.ActionStore{Reader: store, Writer: store}
	service := action.New(config, actionStore, action.Clients{Scale: target}, clock)
	if _, err := service.Reconcile(ctx, first.Namespace, first.Name); err == nil {
		t.Fatal("lost response was not reported")
	}
	var record api.ActionRequest
	if err := store.Get(ctx, client.ObjectKeyFromObject(first), &record); err != nil {
		t.Fatal(err)
	}
	if record.Status.Phase != "Unknown" || record.Status.ObservedReplicas == nil || *record.Status.ObservedReplicas != 3 {
		t.Fatalf("lost response status = %+v", record.Status)
	}
	service = action.New(config, actionStore, action.Clients{Scale: target}, clock)
	for _, request := range []*api.ActionRequest{first, next} {
		if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
			t.Fatal(err)
		}
	}
	if writes := target.live.Load(); writes != 1 {
		t.Fatalf("live writes = %d, want 1", writes)
	}
}

func TestApprovalRevokedBeforeWrite(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "revoked", "10")
	kube := newTestStore(t, request, grant, policy)
	store := checkpointStore{Store: kubernetes.ActionStore{Reader: kube, Writer: kube},
		afterCheckpoint: func(ctx context.Context) error { return kube.Delete(ctx, grant) }}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}},
		store, action.Clients{Scale: target}, func() time.Time { return now })
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record, err := store.Request(ctx, request.Namespace, request.Name)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status.Phase != "Rejected" || record.Status.Reason != "ApprovalMissing" || target.live.Load() != 0 {
		t.Fatalf("revocation produced %+v and %d writes", record.Status, target.live.Load())
	}
	var claims api.ScaleClaimList
	if err := kube.List(ctx, &claims, client.InNamespace(request.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(claims.Items) != 1 || claims.Items[0].Status.HolderUID != "" {
		t.Fatalf("pre-write rejection left a holder: %+v", claims.Items)
	}
}

func TestCheckpointResponseLossDoesNotIssueScaleAfterRestart(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "checkpoint", "10")
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	lost := errors.New("checkpoint response lost")
	failingStore := checkpointStore{Store: store, afterCheckpoint: func(context.Context) error { return lost }}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	config := action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}}
	clock := func() time.Time { return now }
	service := action.New(config, failingStore, action.Clients{Scale: target}, clock)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); !errors.Is(err, lost) {
		t.Fatalf("checkpoint error = %v", err)
	}
	service = action.New(config, store, action.Clients{Scale: target}, clock)
	if after, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil || after <= 0 {
		t.Fatalf("active checkpoint should wait, duration=%s error=%v", after, err)
	}
	now = now.Add(time.Minute)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record, err := store.Request(ctx, request.Namespace, request.Name)
	if err != nil {
		t.Fatal(err)
	}
	if record.Status.Phase != "Unknown" || record.Status.Reason != "ApplyOutcomeNotRecorded" || target.live.Load() != 0 {
		t.Fatalf("recovering checkpoint produced %+v and %d writes", record.Status, target.live.Load())
	}
}

func TestNewIntentReleasesClaimAcquiredForFinishedRequest(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	first, grant, policy := actionObjects(now, "finished", "10")
	next, nextGrant, _ := actionObjects(now, "next", "10")
	kube := newTestStore(t, first, grant, policy, next, nextGrant)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	config := action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}}
	clock := func() time.Time { return now }
	freshWorker := action.New(config, store, action.Clients{Scale: target}, clock)
	lost := errors.New("worker stopped after acquiring stale claim")
	staleWorker := action.New(config, claimRaceStore{Store: store, onAcquire: func(ctx context.Context, claim *api.ScaleClaim) error {
		record, err := store.Request(ctx, first.Namespace, first.Name)
		if err != nil {
			return err
		}
		record.Status.Phase = "Rejected"
		if err := store.UpdateRequest(ctx, record); err != nil {
			return err
		}
		if _, err := freshWorker.Reconcile(ctx, first.Namespace, first.Name); err != nil {
			return err
		}
		if err := store.UpdateClaim(ctx, claim); err != nil {
			return err
		}
		return lost
	}}, action.Clients{Scale: target}, clock)
	if _, err := staleWorker.Reconcile(ctx, first.Namespace, first.Name); !errors.Is(err, lost) {
		t.Fatalf("stale worker error = %v", err)
	}
	for range 2 {
		if _, err := freshWorker.Reconcile(ctx, next.Namespace, next.Name); err != nil {
			t.Fatal(err)
		}
	}
	if target.live.Load() != 1 {
		t.Fatalf("live writes after reclaim = %d, want 1", target.live.Load())
	}
}

func TestReleasingHistoricalActionPreservesLatestCooldown(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "historical", "10")
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	service := action.New(action.Config{Namespace: "workloads", ClusterID: "local", Targets: []string{"app"}},
		store, action.Clients{Scale: target}, func() time.Time { return now })
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	var claims api.ScaleClaimList
	if err := kube.List(ctx, &claims, client.InNamespace(request.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(claims.Items) != 1 {
		t.Fatalf("claims = %d, want 1", len(claims.Items))
	}
	claim := &claims.Items[0]
	now = now.Add(time.Minute)
	latest := metav1.NewTime(now)
	claim.Status.LastAppliedAt = &latest
	if err := store.UpdateClaim(ctx, claim); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	released, err := store.Claim(ctx, claim.Namespace, claim.Name)
	if err != nil {
		t.Fatal(err)
	}
	if released.Status.HolderUID != "" || !released.Status.LastAppliedAt.Equal(&latest) {
		t.Fatalf("released claim = %+v, want cooldown from %s", released.Status, latest)
	}
}
