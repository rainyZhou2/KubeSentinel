package action_test

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type resolutionPolicyRace struct {
	action.Store
	reads int
}

func (s *resolutionPolicyRace) Policy(ctx context.Context, namespace string) (*api.ScalePolicy, error) {
	policy, err := s.Store.Policy(ctx, namespace)
	s.reads++
	if err == nil && s.reads == 2 {
		policy.Generation++
	}
	return policy, err
}

func TestResolutionRequiresFencedVersionAndCommitsBeforeRelease(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "uncertain", "10")
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	config := action.Config{Namespace: request.Namespace, ClusterID: "local", Targets: []string{"app"}}
	clock := func() time.Time { return now }
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}}
	target.onWrite = func(context.Context) error { return errors.New("scale response lost") }
	service := action.New(config, store, action.Clients{Scale: target}, clock)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err == nil {
		t.Fatal("lost response was not recorded")
	}
	var claims api.ScaleClaimList
	if err := kube.List(ctx, &claims); err != nil || len(claims.Items) != 1 {
		t.Fatalf("claims = %v, error = %v", claims.Items, err)
	}
	claim := claims.Items[0]
	digest, err := action.Digest(request)
	if err != nil {
		t.Fatal(err)
	}
	if claim.UID == "" {
		claim.UID = "claim"
		if err := kube.Update(ctx, &claim); err != nil {
			t.Fatal(err)
		}
	}
	resolution := &api.ActionResolution{
		ObjectMeta: metav1.ObjectMeta{Name: request.Name, Namespace: request.Namespace, UID: "resolution", CreationTimestamp: metav1.NewTime(now)},
		Spec: api.ActionResolutionSpec{RequestUID: request.UID, RequestDigest: digest,
			PolicyUID: policy.UID, PolicyGeneration: policy.Generation, ClaimUID: claim.UID, Epoch: claim.Status.Epoch,
			ObservedResourceVersion: "11", AuditReference: "incident/ticket-25", ExpiresAt: metav1.NewTime(now.Add(time.Minute))},
	}
	if err := kube.Create(ctx, resolution); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record, err := store.Request(ctx, request.Namespace, request.Name)
	if err != nil || record.Status.Resolution != nil {
		t.Fatalf("unfenced request = %+v, error = %v", record, err)
	}
	target.target.ResourceVersion = "11"
	changing := &resolutionPolicyRace{Store: store}
	service = action.New(config, changing, action.Clients{Scale: target}, clock)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record, err = store.Request(ctx, request.Namespace, request.Name)
	if err != nil || record.Status.Resolution != nil || changing.reads != 2 {
		t.Fatalf("resolution with changing policy = %+v, policy reads = %d, error = %v", record, changing.reads, err)
	}
	failedRelease := errors.New("claim write unavailable")
	failing := claimRaceStore{Store: store, onAcquire: func(context.Context, *api.ScaleClaim) error { return failedRelease }}
	service = action.New(config, failing, action.Clients{Scale: target}, clock)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); !errors.Is(err, failedRelease) {
		t.Fatalf("expected release error, got %v", err)
	}
	record, err = store.Request(ctx, request.Namespace, request.Name)
	if err != nil || record.Status.Phase != "Unknown" || record.Status.Resolution == nil ||
		record.Status.Resolution.ObservedResourceVersion != "11" || record.Status.Resolution.AuditReference != "incident/ticket-25" {
		t.Fatalf("committed resolution = %+v, error = %v", record, err)
	}
	if err := kube.Delete(ctx, resolution); err != nil {
		t.Fatal(err)
	}
	service = action.New(config, store, action.Clients{Scale: target}, clock)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	released, err := store.Claim(ctx, claim.Namespace, claim.Name)
	if err != nil || released.Status.HolderUID != "" || target.live.Load() != 1 {
		t.Fatalf("released claim = %+v, writes = %d, error = %v", released, target.live.Load(), err)
	}
}

func TestTimedOutRolloutCanBeResolvedWithoutChangingApplyOutcome(t *testing.T) {
	ctx := context.Background()
	now := time.Now().UTC().Truncate(time.Second)
	request, grant, policy := actionObjects(now, "rollout-timeout", "10")
	kube := newTestStore(t, request, grant, policy)
	store := kubernetes.ActionStore{Reader: kube, Writer: kube}
	target := &testTarget{target: action.Target{UID: "target-uid", ResourceVersion: "10", Replicas: 1, ScaleOwner: "manual"}, verifyUnavailable: true}
	config := action.Config{Namespace: request.Namespace, ClusterID: "local", Targets: []string{"app"}}
	service := action.New(config, store, action.Clients{Scale: target}, func() time.Time { return now })
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	target.target.ResourceVersion = "11"
	now = now.Add(11 * time.Minute)
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	name := action.ClaimName(request.Namespace, request.Spec.ClusterID, request.Spec.TargetUID)
	claim, err := store.Claim(ctx, request.Namespace, name)
	if err != nil || claim.Status.HolderUID != request.UID {
		t.Fatalf("timed-out rollout did not hold claim: %+v, %v", claim, err)
	}
	if claim.UID == "" {
		claim.UID = "claim"
		if err := kube.Update(ctx, claim); err != nil {
			t.Fatal(err)
		}
	}
	resolution := &api.ActionResolution{
		ObjectMeta: metav1.ObjectMeta{Name: request.Name, Namespace: request.Namespace, UID: "resolution", CreationTimestamp: metav1.NewTime(now)},
		Spec: api.ActionResolutionSpec{RequestUID: request.UID, RequestDigest: grant.Spec.RequestDigest,
			PolicyUID: policy.UID, PolicyGeneration: policy.Generation, ClaimUID: claim.UID, Epoch: claim.Status.Epoch,
			ObservedResourceVersion: "11", AuditReference: "incident/rollout-timeout", ExpiresAt: metav1.NewTime(now.Add(time.Minute))},
	}
	if err := kube.Create(ctx, resolution); err != nil {
		t.Fatal(err)
	}
	if _, err := service.Reconcile(ctx, request.Namespace, request.Name); err != nil {
		t.Fatal(err)
	}
	record, err := store.Request(ctx, request.Namespace, request.Name)
	if err != nil || record.Status.Phase != "Applied" || record.Status.ResourceVerification != "NotVerified" || record.Status.Resolution == nil {
		t.Fatalf("resolved rollout = %+v, error = %v", record, err)
	}
	released, err := store.Claim(ctx, claim.Namespace, claim.Name)
	if err != nil || released.Status.HolderUID != "" || target.live.Load() != 1 {
		t.Fatalf("resolved claim = %+v, writes = %d, error = %v", released, target.live.Load(), err)
	}
}
