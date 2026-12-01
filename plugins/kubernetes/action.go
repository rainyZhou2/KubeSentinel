package kubernetes

import (
	"context"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

type ActionStore struct {
	Reader client.Reader
	Writer client.Client
}

func (s ActionStore) Request(ctx context.Context, namespace, name string) (*api.ActionRequest, error) {
	var request api.ActionRequest
	err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &request)
	return &request, err
}

func (s ActionStore) Approval(ctx context.Context, namespace, name string) (*api.ActionApproval, error) {
	var approval api.ActionApproval
	err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &approval)
	return &approval, err
}

func (s ActionStore) Resolution(ctx context.Context, namespace, name string) (*api.ActionResolution, error) {
	var resolution api.ActionResolution
	err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &resolution)
	return &resolution, err
}

func (s ActionStore) Policy(ctx context.Context, namespace string) (*api.ScalePolicy, error) {
	var policy api.ScalePolicy
	err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: api.ScalePolicyName}, &policy)
	return &policy, err
}

func (s ActionStore) Claim(ctx context.Context, namespace, name string) (*api.ScaleClaim, error) {
	var claim api.ScaleClaim
	err := s.Reader.Get(ctx, client.ObjectKey{Namespace: namespace, Name: name}, &claim)
	return &claim, err
}

func (s ActionStore) CreateClaim(ctx context.Context, claim *api.ScaleClaim) error {
	return s.Writer.Create(ctx, claim)
}

func (s ActionStore) UpdateClaim(ctx context.Context, claim *api.ScaleClaim) error {
	return s.Writer.Status().Update(ctx, claim)
}

func (s ActionStore) UpdateRequest(ctx context.Context, request *api.ActionRequest) error {
	return s.Writer.Status().Update(ctx, request)
}
