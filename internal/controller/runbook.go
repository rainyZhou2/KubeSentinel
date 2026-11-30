package controller

import (
	"context"
	"errors"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/runbook"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func RegisterRunbook(manager ctrl.Manager, service *runbook.Service) error {
	return ctrl.NewControllerManagedBy(manager).Named("local-runbook").
		For(&api.RunbookRun{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WithOptions(options(1)).
		Complete(reconcile.Func(func(ctx context.Context, req reconcile.Request) (reconcile.Result, error) {
			after, err := service.Reconcile(ctx, req.Namespace, req.Name)
			if errors.Is(err, runbook.ErrInvalidRun) {
				return reconcile.Result{}, reconcile.TerminalError(err)
			}
			return reconcile.Result{RequeueAfter: after}, err
		}))
}
