package kubernetes

import (
	"context"
	"fmt"
	"slices"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type EventStore struct {
	Reader      client.Reader
	Writer      client.Client
	PullEnabled bool
}

func (s EventStore) GetEvent(ctx context.Context, namespace, name string) (*api.ReliabilityEvent, error) {
	return readEventObject(ctx, s.Reader, namespace, name, &api.ReliabilityEvent{})
}
func (s EventStore) GetDelivery(ctx context.Context, namespace, name string) (*api.EventDelivery, error) {
	return readEventObject(ctx, s.Reader, namespace, name, &api.EventDelivery{})
}
func (s EventStore) GetReceipt(ctx context.Context, namespace, name string) (*api.EventReceipt, error) {
	return readEventObject(ctx, s.Reader, namespace, name, &api.EventReceipt{})
}
func readEventObject[T any, P interface {
	*T
	client.Object
}](ctx context.Context, reader client.Reader, namespace, name string, obj P) (P, error) {
	err := reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, obj)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read event state %s/%s: %w", namespace, name, err)
	}
	return obj, nil
}
func (s EventStore) UpdateDelivery(ctx context.Context, obj *api.EventDelivery) error {
	if err := s.Writer.Status().Update(ctx, obj); err != nil {
		return fmt.Errorf("update event delivery status: %w", err)
	}
	return nil
}
func (s EventStore) DeleteEvent(ctx context.Context, obj *api.ReliabilityEvent) error {
	if obj.UID == "" || obj.ResourceVersion == "" {
		return fmt.Errorf("event cleanup requires UID and resourceVersion")
	}
	err := s.Writer.Delete(ctx, obj, client.Preconditions{UID: &obj.UID, ResourceVersion: &obj.ResourceVersion})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete expired event: %w", err)
	}
	return nil
}

func (s EventStore) Publish(ctx context.Context, event api.EventEnvelope) error {
	namespace := event.Target.Namespace
	record, err := s.GetEvent(ctx, namespace, event.ID)
	if err != nil {
		return err
	}
	if record == nil {
		streams := []string{api.LocalStream}
		if s.PullEnabled {
			streams = append(streams, api.PullStream)
		}
		record = &api.ReliabilityEvent{
			ObjectMeta: metav1.ObjectMeta{Name: event.ID, Namespace: namespace},
			Spec:       api.EventSpec{Event: event, Streams: streams},
		}
		if err = s.Writer.Create(ctx, record); apierrors.IsAlreadyExists(err) {
			record, err = s.GetEvent(ctx, namespace, event.ID)
		}
		if err != nil {
			return fmt.Errorf("persist reliability event: %w", err)
		}
	}
	if record == nil || record.UID == "" || !record.DeletionTimestamp.IsZero() || !equality.Semantic.DeepEqual(record.Spec.Event, event) {
		return fmt.Errorf("event %s has conflicting or unavailable durable identity", event.ID)
	}
	if !slices.Contains(record.Spec.Streams, api.LocalStream) {
		return fmt.Errorf("event %s has no local stream", event.ID)
	}
	return s.EnsureDelivery(ctx, record, api.LocalStream)
}

func (s EventStore) EnsureDelivery(ctx context.Context, event *api.ReliabilityEvent, stream string) error {
	name := eventing.DeliveryName(event.Name, stream)
	spec := api.EventDeliverySpec{EventID: event.Name, EventUID: event.UID, Stream: stream}
	item, err := s.GetDelivery(ctx, event.Namespace, name)
	if err != nil {
		return err
	}
	if item == nil {
		item = &api.EventDelivery{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: event.Namespace, Name: name, Labels: map[string]string{"reliability.kubeoperator.io/stream": stream},
				OwnerReferences: []metav1.OwnerReference{{APIVersion: api.GroupVersion.String(), Kind: "ReliabilityEvent", Name: event.Name, UID: event.UID}},
			},
			Spec: spec,
		}
		if err = s.Writer.Create(ctx, item); apierrors.IsAlreadyExists(err) {
			item, err = s.GetDelivery(ctx, event.Namespace, name)
		}
		if err != nil {
			return fmt.Errorf("persist delivery %s: %w", name, err)
		}
	}
	if item == nil || item.Spec != spec || !item.DeletionTimestamp.IsZero() {
		return fmt.Errorf("delivery %s has conflicting or unavailable durable identity", name)
	}
	return nil
}
