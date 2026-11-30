package kubernetes

import (
	"context"
	"errors"
	"testing"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestPublicationResumesAfterJournalCreateResponseLoss(t *testing.T) {
	ctx := context.Background()
	scheme := runtime.NewScheme()
	if err := api.AddEventToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	lost := errors.New("journal create response lost")
	apiClient := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{
		Create: func(ctx context.Context, kube client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
			if _, isEvent := obj.(*api.ReliabilityEvent); isEvent {
				obj.SetUID("durable-event-uid")
				if err := kube.Create(ctx, obj, opts...); err != nil {
					return err
				}
				return lost
			}
			return kube.Create(ctx, obj, opts...)
		},
	}).Build()
	store := EventStore{Reader: apiClient, Writer: apiClient, PullEnabled: true}
	event := api.EventEnvelope{ID: "evt-report", Target: api.TargetRef{Namespace: "prod"}, Rule: "pod.crash_loop"}
	if err := store.Publish(ctx, event); !errors.Is(err, lost) {
		t.Fatalf("expected response loss, received %v", err)
	}
	for range 2 {
		if err := store.Publish(ctx, event); err != nil {
			t.Fatal(err)
		}
	}
	var events api.ReliabilityEventList
	var deliveries api.EventDeliveryList
	if err := apiClient.List(ctx, &events, client.InNamespace("prod")); err != nil {
		t.Fatal(err)
	}
	if err := apiClient.List(ctx, &deliveries, client.InNamespace("prod")); err != nil {
		t.Fatal(err)
	}
	if len(events.Items) != 1 || len(deliveries.Items) != 1 || deliveries.Items[0].Spec.EventUID != "durable-event-uid" {
		t.Fatalf("response loss duplicated journal or delivery: events=%d deliveries=%d", len(events.Items), len(deliveries.Items))
	}
}
