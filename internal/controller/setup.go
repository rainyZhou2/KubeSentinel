package controller

import (
	"context"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/incident"
	"golang.org/x/time/rate"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func Register(manager ctrl.Manager, service *incident.Service, workers int) error {
	recreateOnIncidentDeletion := predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}

	err := ctrl.NewControllerManagedBy(manager).
		Named("deployment-observation").
		For(&appsv1.Deployment{}, builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})).
		Watches(&api.Incident{}, handler.EnqueueRequestsFromMapFunc(targetRequest), builder.WithPredicates(recreateOnIncidentDeletion)).
		WithOptions(options(workers)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			after, err := service.ReconcileDeployment(ctx, req.Namespace, req.Name)
			return reconcile.Result{RequeueAfter: after}, err
		}))
	if err != nil {
		return err
	}

	return ctrl.NewControllerManagedBy(manager).
		Named("incident-lifecycle").
		For(&api.Incident{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&appsv1.Deployment{}, handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
			name := service.DeploymentIncidentName(obj.GetNamespace(), obj.GetName(), obj.GetUID())
			if name == "" {
				return nil
			}
			return request(obj.GetNamespace(), name)
		}), builder.WithPredicates(predicate.ResourceVersionChangedPredicate{})).
		WithOptions(options(workers)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			after, err := service.ReconcileIncident(ctx, req.Namespace, req.Name)
			return reconcile.Result{RequeueAfter: after}, err
		}))
}

func targetRequest(_ context.Context, obj client.Object) []reconcile.Request {
	record := obj.(*api.Incident)
	ref := record.Spec.Target
	if ref.Namespace != record.Namespace || ref.Name == "" {
		return nil
	}
	return request(ref.Namespace, ref.Name)
}

func request(namespace, name string) []reconcile.Request {
	return []reconcile.Request{{NamespacedName: client.ObjectKey{Namespace: namespace, Name: name}}}
}

func options(workers int) controller.Options {
	return controller.Options{
		MaxConcurrentReconciles: workers,
		ReconciliationTimeout:   8 * time.Second,
		RateLimiter: workqueue.NewTypedMaxOfRateLimiter(
			workqueue.NewTypedItemExponentialFailureRateLimiter[reconcile.Request](500*time.Millisecond, time.Minute),
			&workqueue.TypedBucketRateLimiter[reconcile.Request]{Limiter: rate.NewLimiter(5, 10)},
		),
	}
}
