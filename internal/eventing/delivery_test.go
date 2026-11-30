package eventing

import (
	"context"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestPullSchedulePersistsRetryAndAcceptsLateAcknowledgment(t *testing.T) {
	now := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	config := DeliveryConfig{AckWindow: 3 * time.Second, MaxAttempts: 2, RetryBase: time.Second}
	var status api.EventDeliveryStatus
	if delay, changed := advancePull(&status, config, now, false); delay != 3*time.Second || !changed || status.Attempts != 1 {
		t.Fatalf("publish: %#v %s %t", status, delay, changed)
	}
	deadline := status.NextAttemptAt.Time
	if delay, changed := advancePull(&status, config, deadline.Add(-time.Second), false); delay != time.Second || changed {
		t.Fatalf("early reconcile: %#v %s %t", status, delay, changed)
	}
	if _, changed := advancePull(&status, config, deadline, false); !changed || status.Phase != api.DeliveryBackoff || status.Attempts != 1 {
		t.Fatalf("retry: %#v", status)
	}
	advancePull(&status, config, status.NextAttemptAt.Time, false)
	if status.Phase != api.DeliveryAvailable || status.Attempts != 2 {
		t.Fatalf("second window: %#v", status)
	}
	advancePull(&status, config, status.NextAttemptAt.Time, false)
	if status.Phase != api.DeliveryDeadLetter || status.FinishedAt == nil {
		t.Fatalf("dead letter: %#v", status)
	}
	if _, changed := advancePull(&status, config, deadline.Add(time.Minute), true); !changed || status.Phase != api.DeliveryAcknowledged || status.Attempts != 2 {
		t.Fatalf("late ACK: %#v", status)
	}
}

func TestJournalRepairsPullEvenWhileLocalIsPending(t *testing.T) {
	event := &api.ReliabilityEvent{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "event", UID: "event-uid"},
		Spec: api.EventSpec{Event: api.EventEnvelope{ID: "event", Target: api.TargetRef{Namespace: "prod", ClusterID: "cluster"}},
			Streams: []string{api.LocalStream, api.PullStream}},
	}
	store := &journalStore{event: event}
	service := New("prod", "cluster", DeliveryConfig{}, store, nil, time.Now)
	if _, err := service.ReconcileJournal(context.Background(), "prod", event.Name); err != nil ||
		len(store.ensured) != 1 || store.ensured[0] != api.PullStream {
		t.Fatalf("journal repair was blocked by local stream: %v, %v", store.ensured, err)
	}
}

type journalStore struct {
	Store
	event   *api.ReliabilityEvent
	ensured []string
}

func (s *journalStore) GetEvent(context.Context, string, string) (*api.ReliabilityEvent, error) {
	return s.event, nil
}
func (s *journalStore) GetDelivery(_ context.Context, _, name string) (*api.EventDelivery, error) {
	if name == DeliveryName(s.event.Name, api.LocalStream) {
		return &api.EventDelivery{Spec: api.EventDeliverySpec{EventUID: s.event.UID}}, nil
	}
	return nil, nil
}
func (s *journalStore) EnsureDelivery(_ context.Context, _ *api.ReliabilityEvent, stream string) error {
	s.ensured = append(s.ensured, stream)
	return nil
}

func TestReceiptRequiresCurrentDeliveryUIDAndOwner(t *testing.T) {
	delivery := &api.EventDelivery{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: "evt-test-pull", UID: "delivery"},
		Spec:       api.EventDeliverySpec{EventID: "evt-test", Stream: api.PullStream},
	}
	receipt := &api.EventReceipt{
		ObjectMeta: metav1.ObjectMeta{Namespace: "prod", Name: delivery.Name},
		Spec:       api.EventReceiptSpec{EventID: delivery.Spec.EventID, DeliveryUID: delivery.UID},
	}
	if ValidReceipt(receipt, delivery) {
		t.Fatal("ownerless receipt accepted")
	}
	receipt.OwnerReferences = []metav1.OwnerReference{{
		Kind: "EventDelivery", APIVersion: api.GroupVersion.String(), Name: delivery.Name, UID: delivery.UID,
	}}
	if !ValidReceipt(receipt, delivery) {
		t.Fatal("matching receipt rejected")
	}
	delivery.UID = "replacement"
	if ValidReceipt(receipt, delivery) {
		t.Fatal("receipt acknowledged a replacement delivery")
	}
}
