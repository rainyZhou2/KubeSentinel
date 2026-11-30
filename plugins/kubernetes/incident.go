package kubernetes

import (
	"context"
	"fmt"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type IncidentStore struct {
	Reader client.Reader
	Writer client.Client
}

func (s IncidentStore) Get(ctx context.Context, namespace, name string) (*api.Incident, error) {
	var record api.Incident
	err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &record)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("get Incident %s/%s: %w", namespace, name, err)
	}
	return &record, nil
}

func (s IncidentStore) Ensure(ctx context.Context, desired *api.Incident) error {
	record, err := s.Get(ctx, desired.Namespace, desired.Name)
	if err != nil {
		return err
	}
	if record == nil {
		err = s.Writer.Create(ctx, desired)
		if err == nil {
			return nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return fmt.Errorf("create Incident: %w", err)
		}
		record, err = s.Get(ctx, desired.Namespace, desired.Name)
		if err != nil {
			return err
		}
	}
	if record == nil {
		return fmt.Errorf("Incident %s/%s disappeared after create conflict", desired.Namespace, desired.Name)
	}
	if record.Spec.Target != desired.Spec.Target || record.Spec.Rule != desired.Spec.Rule {
		return fmt.Errorf("Incident %s/%s has a conflicting identity", desired.Namespace, desired.Name)
	}
	return nil
}

func (s IncidentStore) UpdateStatus(ctx context.Context, record *api.Incident) error {
	if err := s.Writer.Status().Update(ctx, record); err != nil {
		return fmt.Errorf("update Incident status: %w", err)
	}
	return nil
}

func (s IncidentStore) Delete(ctx context.Context, record *api.Incident) error {
	if record.UID == "" || record.ResourceVersion == "" {
		return fmt.Errorf("Incident cleanup requires UID and resourceVersion")
	}
	err := s.Writer.Delete(ctx, record, client.Preconditions{UID: &record.UID, ResourceVersion: &record.ResourceVersion})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete expired Incident: %w", err)
	}
	return nil
}
