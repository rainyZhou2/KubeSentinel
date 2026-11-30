package main

import (
	"context"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	"github.com/rainyZhou2/KubeOperator/internal/runbook"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func installTestRunbook(t *testing.T, ctx context.Context, kube client.Client) {
	t.Helper()
	template := &api.Runbook{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "inspect"},
		Spec:       api.RunbookSpec{Version: "v1", DeadlineSeconds: 60, Steps: []api.RunbookStep{api.InspectTarget}},
	}
	policy := &api.ReliabilityPolicy{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: api.NamespacePolicyName},
		Spec: api.ReliabilityPolicySpec{
			Mode: api.PolicyRuleDriven, EventTypes: []string{api.RiskDetected}, Rules: []string{"deployment.single_replica"}, RunbookRef: template.Name,
		},
	}
	for _, object := range []client.Object{template, policy} {
		if err := kube.Create(ctx, object); err != nil {
			t.Fatal(err)
		}
	}
}

func expectEvent(t *testing.T, ctx context.Context, kube client.Client, typ, rule string, target types.UID) *api.ReliabilityEvent {
	t.Helper()
	var found *api.ReliabilityEvent
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		var events api.ReliabilityEventList
		if err := kube.List(ctx, &events, client.InNamespace("workloads")); err != nil {
			return false, err
		}
		for i := range events.Items {
			record := &events.Items[i]
			event := record.Spec.Event
			if event.Type == typ && event.Rule == rule && event.Target.UID == target {
				found = record
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("wait for %s %s event: %v", typ, rule, err)
	}
	return found
}

func waitForTestRun(t *testing.T, ctx context.Context, kube client.Client, event *api.ReliabilityEvent) {
	t.Helper()
	key := client.ObjectKey{Namespace: event.Namespace, Name: runbook.Name(event.Spec.Event.Source, event.Name)}
	var run api.RunbookRun
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, key, &run); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return run.Status.Phase == api.RunbookSucceeded, nil
	})
	if err != nil || run.Status.BusinessVerification != api.TargetUnknown || len(run.Status.Results) != 1 ||
		run.Spec.Target.UID != event.Spec.Event.Target.UID {
		t.Fatalf("local run: %#v, error %v", run.Status, err)
	}
}

func expectPullDelivery(t *testing.T, ctx context.Context, kube client.Client, event *api.ReliabilityEvent, accept func(api.EventDeliveryStatus) bool) *api.EventDelivery {
	t.Helper()
	key := client.ObjectKey{Namespace: event.Namespace, Name: eventing.DeliveryName(event.Name, api.PullStream)}
	var delivery api.EventDelivery
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, key, &delivery); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return delivery.Spec.EventID == event.Name && delivery.Spec.EventUID == event.UID && accept(delivery.Status), nil
	})
	if err != nil {
		t.Fatalf("pull delivery status %#v: %v", delivery.Status, err)
	}
	return &delivery
}

func commitPullReceipt(t *testing.T, ctx context.Context, kube client.Client, delivery *api.EventDelivery) {
	t.Helper()
	receipt := func() *api.EventReceipt {
		return &api.EventReceipt{
			ObjectMeta: metav1.ObjectMeta{Namespace: delivery.Namespace, Name: delivery.Name,
				OwnerReferences: []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "EventDelivery", Name: delivery.Name, UID: delivery.UID}},
			},
			Spec: api.EventReceiptSpec{EventID: delivery.Spec.EventID, DeliveryUID: delivery.UID},
		}
	}
	if err := kube.Create(ctx, receipt()); err != nil {
		t.Fatal(err)
	}
	if err := kube.Create(ctx, receipt()); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("duplicate receipt accepted: %v", err)
	}
}

func verifyEventReplay(t *testing.T, ctx context.Context, kube client.Client, event *api.ReliabilityEvent) {
	t.Helper()
	store := kubernetes.EventStore{Reader: kube, Writer: kube, PullEnabled: true}
	if err := store.Publish(ctx, event.Spec.Event); err != nil {
		t.Fatalf("repeat publication: %v", err)
	}
	var runs api.RunbookRunList
	if err := kube.List(ctx, &runs, client.InNamespace(event.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(runs.Items) != 1 || runs.Items[0].Spec.EventID != event.Name {
		t.Fatalf("expected exactly one run, found %d", len(runs.Items))
	}
}

func verifyOutboxProtection(t *testing.T, ctx context.Context, kube client.Client, sources ...client.Object) {
	t.Helper()
	patch := client.RawPatch(types.MergePatchType, []byte(`{"status":{"outbox":null}}`))
	for _, source := range sources {
		if err := kube.Status().Patch(ctx, source.DeepCopyObject().(client.Object), patch); !apierrors.IsInvalid(err) {
			t.Fatalf("legacy status update must not erase committed outbox from %T: %v", source, err)
		}
	}
}

func verifyJournalRepair(t *testing.T, ctx context.Context, kube client.Client, base *api.ReliabilityEvent) {
	t.Helper()
	envelope := base.Spec.Event
	envelope.ID, envelope.Rule = "evt-envtest-orphan", "test.orphan"
	record := &api.ReliabilityEvent{ObjectMeta: metav1.ObjectMeta{Name: envelope.ID, Namespace: base.Namespace},
		Spec: api.EventSpec{Event: envelope, Streams: []string{api.LocalStream, api.PullStream}}}
	if err := kube.Create(ctx, record); err != nil {
		t.Fatal(err)
	}
	expectPullDelivery(t, ctx, kube, record, func(status api.EventDeliveryStatus) bool { return status.Attempts > 0 })
	var delivery api.EventDelivery
	key := client.ObjectKey{Namespace: record.Namespace, Name: eventing.DeliveryName(record.Name, api.LocalStream)}
	if err := kube.Get(ctx, key, &delivery); err != nil || delivery.Spec.EventUID != record.UID {
		t.Fatalf("orphan journal was not repaired: %v", err)
	}
}
