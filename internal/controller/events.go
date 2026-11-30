package controller

import (
	"context"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

type EventPublisher interface {
	Publish(context.Context, api.EventEnvelope) error
}

func RegisterEvents(manager ctrl.Manager, namespace, clusterID string, publisher EventPublisher, service *eventing.Service) error {
	outbox := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return sourcePending(e.Object) > 0 },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return readyOutboxUpdate(e.ObjectOld, e.ObjectNew)
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	if err := ctrl.NewControllerManagedBy(manager).Named("event-outbox").
		For(&api.Incident{}, builder.WithPredicates(outbox)).
		Watches(&api.ReliabilityReport{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
			return request(obj.GetNamespace(), obj.GetName())
		}), builder.WithPredicates(outbox)).
		WithOptions(options(1)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			if req.Namespace != namespace {
				return reconcile.Result{}, nil
			}
			return publishSource(ctx, manager.GetAPIReader(), manager.GetClient(), publisher, req.NamespacedName, clusterID)
		})); err != nil {
		return err
	}

	if err := ctrl.NewControllerManagedBy(manager).Named("event-delivery").
		For(&api.EventDelivery{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&api.EventReceipt{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
			return request(obj.GetNamespace(), obj.GetName())
		})).
		WithOptions(options(2)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			after, err := service.ReconcileDelivery(ctx, req.Namespace, req.Name)
			return reconcile.Result{RequeueAfter: after}, err
		})); err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(manager).Named("event-retention").
		For(&api.ReliabilityEvent{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WithOptions(options(1)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			after, err := service.ReconcileJournal(ctx, req.Namespace, req.Name)
			return reconcile.Result{RequeueAfter: after}, err
		}))
}

func sourcePending(obj client.Object) int {
	_, outbox := sourceOutbox(obj)
	return len(outbox.Pending)
}

func sourceOutbox(obj client.Object) (string, *api.Outbox) {
	switch source := obj.(type) {
	case *api.Incident:
		return "Incident", &source.Status.Outbox
	case *api.ReliabilityReport:
		return "ReliabilityReport", &source.Status.Outbox
	default:
		panic("unexpected event outbox source")
	}
}

func readyOutboxUpdate(old, current client.Object) bool {
	_, before := sourceOutbox(old)
	_, after := sourceOutbox(current)
	if len(after.Pending) == 0 {
		return false
	}
	return old.GetUID() != current.GetUID() || before.Sequence != after.Sequence ||
		len(before.Pending) != len(after.Pending) || before.Pending[0].ID != after.Pending[0].ID
}
