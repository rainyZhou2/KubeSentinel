package eventing

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type DeliveryConfig struct {
	AckWindow   time.Duration
	RetryBase   time.Duration
	MaxAttempts int32
	Retention   time.Duration
}
type Store interface {
	GetEvent(context.Context, string, string) (*api.ReliabilityEvent, error)
	GetDelivery(context.Context, string, string) (*api.EventDelivery, error)
	GetReceipt(context.Context, string, string) (*api.EventReceipt, error)
	UpdateDelivery(context.Context, *api.EventDelivery) error
	DeleteEvent(context.Context, *api.ReliabilityEvent) error
	EnsureDelivery(context.Context, *api.ReliabilityEvent, string) error
}
type Consumer interface {
	Consume(context.Context, api.EventEnvelope) error
}

type Service struct {
	namespace string
	clusterID string
	config    DeliveryConfig
	store     Store
	consumer  Consumer
	now       func() time.Time
}

func New(namespace, clusterID string, config DeliveryConfig, store Store, consumer Consumer, now func() time.Time) *Service {
	return &Service{namespace: namespace, clusterID: clusterID, config: config, store: store, consumer: consumer, now: now}
}

func DeliveryName(eventID, stream string) string { return eventID + "-" + stream }

func (s *Service) ReconcileDelivery(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.namespace {
		return 0, nil
	}
	delivery, err := s.store.GetDelivery(ctx, namespace, name)
	if err != nil || delivery == nil || !delivery.DeletionTimestamp.IsZero() || delivery.Status.Phase == api.DeliveryAcknowledged {
		return 0, err
	}
	spec := delivery.Spec
	if (spec.Stream != api.LocalStream && spec.Stream != api.PullStream) || name != DeliveryName(spec.EventID, spec.Stream) {
		return 0, errors.New("delivery identity is invalid")
	}
	event, err := s.store.GetEvent(ctx, namespace, spec.EventID)
	if err != nil || event == nil || !event.DeletionTimestamp.IsZero() {
		return 0, err
	}
	if event.UID != spec.EventUID || event.Spec.Event.ID != event.Name || !slices.Contains(event.Spec.Streams, spec.Stream) ||
		event.Spec.Event.Target.Namespace != namespace || event.Spec.Event.Target.Tenant != namespace || event.Spec.Event.Target.ClusterID != s.clusterID {
		return 0, errors.New("delivery is not bound to the configured event shard")
	}
	now := s.now()
	if spec.Stream == api.PullStream {
		receipt, err := s.store.GetReceipt(ctx, namespace, name)
		if err != nil {
			return 0, err
		}
		after, changed := advancePull(&delivery.Status, s.config, now, ValidReceipt(receipt, delivery))
		if changed {
			return after, s.store.UpdateDelivery(ctx, delivery)
		}
		return after, nil
	}
	if delivery.Status.Phase == api.DeliveryDeadLetter {
		return 0, nil
	}
	if delay := remaining(delivery.Status.NextAttemptAt, now); delay > 0 && delay <= 5*time.Minute {
		return delay, nil
	}
	processing, cancel := context.WithTimeout(ctx, 5*time.Second)
	err = s.consumer.Consume(processing, event.Spec.Event)
	cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	delivery.Status.Attempts++
	now = s.now()
	if err == nil {
		finish(&delivery.Status, api.DeliveryAcknowledged, "LocalConsumerCommitted", now)
	} else {
		retry(&delivery.Status, s.config, now, "LocalConsumerFailed")
	}
	after := remaining(delivery.Status.NextAttemptAt, now)
	return after, errors.Join(err, s.store.UpdateDelivery(ctx, delivery))
}

func (s *Service) ReconcileJournal(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.namespace {
		return 0, nil
	}
	event, err := s.store.GetEvent(ctx, namespace, name)
	if err != nil || event == nil || !event.DeletionTimestamp.IsZero() {
		return 0, err
	}
	if event.Spec.Event.ID != event.Name || event.Spec.Event.Target.Namespace != namespace ||
		event.Spec.Event.Target.ClusterID != s.clusterID || len(event.Spec.Streams) == 0 {
		return 0, nil
	}
	var latest time.Time
	allFinished := true
	var failures []error
	for _, stream := range event.Spec.Streams {
		if stream != api.LocalStream && stream != api.PullStream {
			return 0, errors.New("event journal stream is invalid")
		}
		delivery, err := s.store.GetDelivery(ctx, namespace, DeliveryName(event.Name, stream))
		if err != nil {
			failures = append(failures, err)
			allFinished = false
			continue
		}
		if delivery == nil {
			failures = append(failures, s.store.EnsureDelivery(ctx, event, stream))
			allFinished = false
			continue
		}
		if delivery.Spec.EventUID != event.UID || delivery.Status.FinishedAt == nil ||
			(delivery.Status.Phase != api.DeliveryAcknowledged && delivery.Status.Phase != api.DeliveryDeadLetter) {
			allFinished = false
			continue
		}
		if done := delivery.Status.FinishedAt.Time; done.After(latest) {
			latest = done
		}
	}
	if err := errors.Join(failures...); err != nil {
		return 0, err
	}
	if !allFinished {
		return 30 * time.Second, nil
	}
	if after := latest.Add(s.config.Retention).Sub(s.now()); after > 0 {
		return after, nil
	}
	return 0, s.store.DeleteEvent(ctx, event)
}

func ValidReceipt(receipt *api.EventReceipt, delivery *api.EventDelivery) bool {
	if receipt == nil || !receipt.DeletionTimestamp.IsZero() || delivery.Spec.Stream != api.PullStream ||
		receipt.Namespace != delivery.Namespace || receipt.Name != delivery.Name ||
		receipt.Spec.EventID != delivery.Spec.EventID || receipt.Spec.DeliveryUID != delivery.UID {
		return false
	}
	for _, owner := range receipt.OwnerReferences {
		if owner.APIVersion == api.GroupVersion.String() && owner.Kind == "EventDelivery" && owner.Name == delivery.Name && owner.UID == delivery.UID {
			return true
		}
	}
	return false
}

func advancePull(status *api.EventDeliveryStatus, config DeliveryConfig, now time.Time, acknowledged bool) (time.Duration, bool) {
	if status.Phase == api.DeliveryAcknowledged {
		return 0, false
	}
	if acknowledged && status.Attempts > 0 {
		finish(status, api.DeliveryAcknowledged, "ReceiptCommitted", now)
		return 0, true
	}
	if status.Phase == api.DeliveryDeadLetter {
		return 0, false
	}
	deadlineBound := 5 * time.Minute
	if status.Phase == api.DeliveryAvailable {
		deadlineBound = config.AckWindow
	}
	if delay := remaining(status.NextAttemptAt, now); delay > 0 && delay <= deadlineBound {
		return delay, false
	}
	if status.Phase == api.DeliveryAvailable {
		retry(status, config, now, "AckDeadlineExceeded")
	} else {
		status.Phase = api.DeliveryAvailable
		status.Attempts++
		status.Reason = "AwaitingReceipt"
		next := metav1.NewTime(now.Add(config.AckWindow).UTC())
		status.NextAttemptAt = &next
	}
	return remaining(status.NextAttemptAt, now), true
}

func retry(status *api.EventDeliveryStatus, config DeliveryConfig, now time.Time, reason string) {
	if status.Attempts >= config.MaxAttempts {
		finish(status, api.DeliveryDeadLetter, reason, now)
		return
	}
	status.Phase = api.DeliveryBackoff
	status.Reason = reason
	delay := min(config.RetryBase*time.Duration(1<<min(max(status.Attempts-1, 0), 8)), 5*time.Minute)
	delay = min(delay+time.Duration(rand.Int64N(int64(delay/5+1))), 5*time.Minute)
	next := metav1.NewTime(now.Add(delay).UTC())
	status.NextAttemptAt = &next
}

func finish(status *api.EventDeliveryStatus, phase api.DeliveryPhase, reason string, now time.Time) {
	finished := metav1.NewTime(now.UTC())
	status.FinishedAt = &finished
	status.NextAttemptAt = nil
	status.Phase, status.Reason = phase, reason
}

func remaining(deadline *metav1.Time, now time.Time) time.Duration {
	if deadline == nil {
		return 0
	}
	return max(deadline.Sub(now), 0)
}

func ValidateOrigin(event api.EventEnvelope, namespace, clusterID string, origin api.EventOrigin) error {
	if event.Origin != origin || event.ID == "" || event.Target.Namespace != namespace || event.Target.Tenant != namespace || event.Target.ClusterID != clusterID {
		return fmt.Errorf("event outbox entry does not match its source identity")
	}
	return nil
}
