package action

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

var ErrRollbackDenied = errors.New("rollback prerequisites failed")

func validOperation(spec api.ActionRequestSpec) bool {
	switch spec.Operation {
	case "":
		return spec.Replicas > 0 && spec.Rollback == nil
	case api.OperationRollback:
		intent := spec.Rollback
		if spec.Replicas != 0 || intent == nil || intent.ReplicaSetName == "" ||
			intent.ReplicaSetUID == "" || intent.Revision < 1 || len(intent.TemplateDigest) != 64 ||
			intent.TemplateDigest != strings.ToLower(intent.TemplateDigest) {
			return false
		}
		_, err := hex.DecodeString(intent.TemplateDigest)
		return err == nil
	default:
		return false
	}
}

func (s *Service) preflightRollback(ctx context.Context, request *api.ActionRequest, policy *api.ScalePolicy) (Target, string, error) {
	spec := request.Spec
	if !slices.Contains(policy.Spec.RollbackTargets, api.RollbackTargetPolicy{
		TargetName: spec.TargetName, TemplateDigest: spec.Rollback.TemplateDigest,
	}) {
		return Target{}, "RollbackRevisionNotAllowed", nil
	}
	target, err := s.rollback.Inspect(ctx, request.Namespace, spec.TargetName, *spec.Rollback)
	switch {
	case apierrors.IsNotFound(err):
		return Target{}, "TargetNotFound", nil
	case errors.Is(err, ErrRollbackDenied):
		return Target{}, "RollbackPrerequisiteDenied", nil
	case err != nil:
		return Target{}, "", fmt.Errorf("inspect rollback target: %w", err)
	case target.UID != spec.TargetUID || target.ResourceVersion != spec.ExpectedResourceVersion:
		return Target{}, "TargetChanged", nil
	case spec.Runbook != nil && spec.Runbook.ExpectedTemplateDigest != "" &&
		target.TemplateDigest != spec.Runbook.ExpectedTemplateDigest:
		return Target{}, "RunbookTemplateChanged", nil
	default:
		return target, "", nil
	}
}

func (s *Service) submit(ctx context.Context, request *api.ActionRequest, target Target, dryRun bool, beforeWrite func(context.Context) error) error {
	spec := request.Spec
	if spec.Operation == api.OperationRollback {
		return s.rollback.Update(ctx, request.Namespace, spec.TargetName, target, *spec.Rollback, dryRun, beforeWrite)
	}
	return s.target.Update(ctx, request.Namespace, spec.TargetName, target, spec.Replicas, dryRun)
}

func outcomeReason(request *api.ActionRequest, scale, rollback string) string {
	if request.Spec.Operation == api.OperationRollback {
		return rollback
	}
	return scale
}

type rollbackAuthorizationError struct {
	reason string
	cause  error
}

func (e *rollbackAuthorizationError) Error() string { return e.reason }
func (e *rollbackAuthorizationError) Unwrap() error { return e.cause }

func (s *Service) checkRollbackAuthorization(ctx context.Context, request *api.ActionRequest, expected *api.ScalePolicy, deadline time.Time) error {
	policy, authorizationDeadline, reason, err := s.authorize(ctx, request)
	switch {
	case err != nil:
		return &rollbackAuthorizationError{reason: "AuthorizationUnavailable", cause: err}
	case reason != "":
		return &rollbackAuthorizationError{reason: reason}
	case policy.UID != expected.UID || policy.Generation != expected.Generation:
		return &rollbackAuthorizationError{reason: "PolicyChanged"}
	case !authorizationDeadline.Equal(deadline):
		return &rollbackAuthorizationError{reason: "ApprovalChanged"}
	default:
		return nil
	}
}
