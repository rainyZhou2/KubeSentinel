package controller

import (
	"context"
	"errors"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/investigation"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func RegisterInvestigation(manager ctrl.Manager, service *investigation.Service) error {
	confirmedOutage := predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool {
			return investigation.NeedsInvestigation(e.Object.(*api.Incident))
		},
		UpdateFunc: func(e event.UpdateEvent) bool {
			old := e.ObjectOld.(*api.Incident)
			current := e.ObjectNew.(*api.Incident)
			return investigation.NeedsInvestigation(current) &&
				(old.Status.Occurrences != current.Status.Occurrences || !investigation.NeedsInvestigation(old))
		},
		DeleteFunc:  func(event.DeleteEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
	}
	return ctrl.NewControllerManagedBy(manager).
		Named("incident-investigation").
		For(&api.Incident{}, builder.WithPredicates(confirmedOutage)).
		WithOptions(options(1)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			after, err := service.Reconcile(ctx, req.Namespace, req.Name)
			if errors.Is(err, investigation.ErrStatusNotPersisted) {
				return reconcile.Result{}, reconcile.TerminalError(err)
			}
			return reconcile.Result{RequeueAfter: after}, err
		}))
}
