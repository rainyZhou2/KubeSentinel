package controller

import (
	"context"
	"errors"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

const publicationBatch = 8

func publishSource(ctx context.Context, reader client.Reader, writer client.Client, publisher EventPublisher, key client.ObjectKey, clusterID string) (reconcile.Result, error) {
	var source client.Object = &api.Incident{}
	if key.Name == api.NamespaceReportName {
		source = &api.ReliabilityReport{}
	}
	if err := reader.Get(ctx, key, source); err != nil {
		return reconcile.Result{}, client.IgnoreNotFound(err)
	}
	if !source.GetDeletionTimestamp().IsZero() {
		return reconcile.Result{}, nil
	}
	kind, outbox := sourceOutbox(source)
	if len(outbox.Pending) == 0 {
		return reconcile.Result{}, nil
	}
	origin := api.EventOrigin{Kind: kind, Name: key.Name, UID: source.GetUID()}

	count := 0
	var publishErr error
	for _, item := range outbox.Pending[:min(len(outbox.Pending), publicationBatch)] {
		if err := eventing.ValidateOrigin(item, key.Namespace, clusterID, origin); err != nil {
			publishErr = err
			break
		}
		if err := publisher.Publish(ctx, item); err != nil {
			publishErr = err
			break
		}
		count++
	}
	if count > 0 {
		outbox.Pending = outbox.Pending[count:]
		if err := writer.Status().Update(ctx, source); err != nil && !apierrors.IsNotFound(err) {
			return reconcile.Result{}, errors.Join(publishErr, err)
		}
	}
	if publishErr != nil {
		return reconcile.Result{}, publishErr
	}
	if len(outbox.Pending) > 0 {
		return reconcile.Result{RequeueAfter: 100 * time.Millisecond}, nil
	}
	return reconcile.Result{}, nil
}
