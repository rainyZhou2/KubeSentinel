package controller

import (
	"context"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

func RegisterScaleWorker(manager ctrl.Manager, service *action.Service) error {
	workerOptions := options(2)
	workerOptions.ReconciliationTimeout = 22 * time.Second
	return ctrl.NewControllerManagedBy(manager).Named("deployment-scale").
		For(&api.ActionRequest{}).Watches(&api.ActionResolution{}, &handler.EnqueueRequestForObject{}).WithOptions(workerOptions).
		Complete(reconcile.Func(func(ctx context.Context, request reconcile.Request) (reconcile.Result, error) {
			after, err := service.Reconcile(ctx, request.Namespace, request.Name)
			return reconcile.Result{RequeueAfter: after}, err
		}))
}
