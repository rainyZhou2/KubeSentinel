package kubernetes

import (
	"context"
	"errors"
	"fmt"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type DeploymentReader struct {
	Reader client.Reader
}

func (r DeploymentReader) ReadDeployment(ctx context.Context, namespace, name string) (observation.Deployment, error) {
	var deployment appsv1.Deployment
	if err := r.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &deployment); err != nil {
		if apierrors.IsNotFound(err) {
			return observation.Deployment{}, errors.Join(observation.ErrDeploymentNotFound, err)
		}
		return observation.Deployment{}, fmt.Errorf("get Deployment %s/%s: %w", namespace, name, err)
	}
	return deploymentSnapshot(&deployment), nil
}

func deploymentSnapshot(deployment *appsv1.Deployment) observation.Deployment {
	snapshot := observation.Deployment{
		UID: string(deployment.UID), ResourceVersion: deployment.ResourceVersion, Generation: deployment.Generation, ObservedGeneration: deployment.Status.ObservedGeneration,
		DesiredReplicas: 1, AvailableReplicas: deployment.Status.AvailableReplicas, Deleting: !deployment.DeletionTimestamp.IsZero(),
	}
	if deployment.Spec.Replicas != nil {
		snapshot.DesiredReplicas = *deployment.Spec.Replicas
	}
	for _, condition := range deployment.Status.Conditions {
		if condition.Type == appsv1.DeploymentAvailable {
			snapshot.AvailabilitySince = condition.LastTransitionTime.Time
			switch condition.Status {
			case corev1.ConditionTrue:
				snapshot.Availability = observation.Available
			case corev1.ConditionFalse:
				snapshot.Availability = observation.Unavailable
			}
			break
		}
	}
	return snapshot
}
