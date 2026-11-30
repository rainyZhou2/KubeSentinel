package main

import (
	"context"
	"fmt"
	"net/http"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
)

func readiness(reader client.Reader, namespace string, useLease bool) healthz.Checker {
	return func(req *http.Request) error {
		ctx, cancel := context.WithTimeout(req.Context(), 2*time.Second)
		defer cancel()
		if useLease {
			key := client.ObjectKey{Namespace: namespace, Name: leaseName}
			if err := reader.Get(ctx, key, &coordinationv1.Lease{}); err != nil {
				return fmt.Errorf("read observer Lease: %w", err)
			}
		}
		if err := reader.List(ctx, &appsv1.DeploymentList{}, client.InNamespace(namespace), client.Limit(1)); err != nil {
			return fmt.Errorf("access Deployment API: %w", err)
		}
		if err := reader.List(ctx, &api.IncidentList{}, client.InNamespace(namespace), client.Limit(1)); err != nil {
			return fmt.Errorf("access Incident API: %w", err)
		}
		return nil
	}
}
