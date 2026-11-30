package kubernetes

import (
	"context"
	"fmt"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type ReportStore struct {
	Reader client.Reader
	Writer client.Client
}

func (s ReportStore) Get(ctx context.Context, namespace, name string) (*api.ReliabilityReport, error) {
	var report api.ReliabilityReport
	if err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &report); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read ReliabilityReport: %w", err)
	}
	return &report, nil
}

func (s ReportStore) UpdateStatus(ctx context.Context, report *api.ReliabilityReport) error {
	if err := s.Writer.Status().Update(ctx, report); err != nil {
		return fmt.Errorf("update ReliabilityReport status: %w", err)
	}
	return nil
}
