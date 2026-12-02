package controller

import (
	"context"
	"errors"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/reporting"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func RegisterReport(manager ctrl.Manager, service *reporting.Service) error {
	reportOptions := options(1)
	reportOptions.ReconciliationTimeout = 14 * time.Second
	return ctrl.NewControllerManagedBy(manager).Named("namespace-report").
		For(&api.ReliabilityReport{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		WithOptions(reportOptions).
		Complete(reconcile.Func(func(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
			after, err := service.Reconcile(ctx, request.Namespace, request.Name)
			if errors.Is(err, reporting.ErrInvalidScope) {
				return reconcile.Result{}, reconcile.TerminalError(err)
			}
			return reconcile.Result{RequeueAfter: after}, err
		}))
}
