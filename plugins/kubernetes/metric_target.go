package kubernetes

import (
	"context"
	"errors"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type MetricTargetReader struct {
	Reader client.Reader
}

func (r MetricTargetReader) ResolveMetricTarget(ctx context.Context, namespace, kind, name string) (observation.Ref, error) {
	key := client.ObjectKey{Namespace: namespace, Name: name}
	switch kind {
	case "Deployment":
		var item appsv1.Deployment
		if err := r.Reader.Get(ctx, key, &item); err != nil {
			return observation.Ref{}, client.IgnoreNotFound(err)
		}
		if item.DeletionTimestamp.IsZero() {
			return objectRef(kind, &item), nil
		}
	case "PersistentVolumeClaim":
		var item corev1.PersistentVolumeClaim
		if err := r.Reader.Get(ctx, key, &item); err != nil {
			return observation.Ref{}, client.IgnoreNotFound(err)
		}
		if item.DeletionTimestamp.IsZero() && item.Status.Phase == corev1.ClaimBound && item.Spec.VolumeName != "" {
			return objectRef(kind, &item), nil
		}
	default:
		return observation.Ref{}, errors.New("metric target kind is unsupported")
	}
	return observation.Ref{}, nil
}
