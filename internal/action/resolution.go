package action

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const resolutionLifetime = 10 * time.Minute

func (s *Service) resolve(ctx context.Context, request *api.ActionRequest) error {
	if !resolutionEligible(request) {
		return nil
	}
	if request.Status.Resolution != nil {
		return s.release(ctx, request)
	}
	if request.Status.Epoch < 1 || request.Status.FinishedAt == nil ||
		!slices.Contains(s.config.Targets, request.Spec.TargetName) {
		return nil
	}
	resolution, err := s.store.Resolution(ctx, request.Namespace, request.Name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read action resolution: %w", err)
	}
	spec := resolution.Spec
	eligibleSince := request.Status.FinishedAt.Time
	if request.Status.Phase == phaseApplied {
		eligibleSince = eligibleSince.Add(verificationWindow)
	}
	if resolution.UID == "" || !resolution.DeletionTimestamp.IsZero() ||
		len(resolution.OwnerReferences) != 0 || len(resolution.Finalizers) != 0 ||
		spec.RequestUID != request.UID || spec.ClaimUID == "" || spec.Epoch != request.Status.Epoch ||
		spec.ObservedResourceVersion == "" || spec.ObservedResourceVersion == request.Spec.ExpectedResourceVersion ||
		strings.TrimSpace(spec.AuditReference) == "" ||
		resolution.CreationTimestamp.Time.Before(eligibleSince) ||
		!s.now().Before(spec.ExpiresAt.Time) || spec.ExpiresAt.After(resolution.CreationTimestamp.Add(resolutionLifetime)) {
		return nil
	}
	digest, err := Digest(request)
	if err != nil {
		return fmt.Errorf("digest action for resolution: %w", err)
	}
	if spec.RequestDigest != digest {
		return nil
	}

	name := ClaimName(request.Namespace, request.Spec.ClusterID, request.Spec.TargetUID)
	claim, err := s.store.Claim(ctx, request.Namespace, name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read claim for resolution: %w", err)
	}
	if !claimHeldBy(claim, request) || claim.UID != spec.ClaimUID || claim.Status.Epoch != spec.Epoch ||
		!claim.DeletionTimestamp.IsZero() || claim.Spec.TargetUID != request.Spec.TargetUID ||
		claim.Spec.ClusterID != request.Spec.ClusterID || claim.Spec.TargetName != request.Spec.TargetName {
		return nil
	}
	target, err := s.target.Observe(ctx, request.Namespace, request.Spec.TargetName)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("observe target for action resolution: %w", err)
	}
	if target.UID != request.Spec.TargetUID || target.ResourceVersion != spec.ObservedResourceVersion {
		return nil
	}
	valid, err := s.resolutionPolicyMatches(ctx, request, spec)
	if !valid || err != nil {
		return err
	}
	current, err := s.store.Resolution(ctx, request.Namespace, request.Name)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("recheck action resolution: %w", err)
	}
	now := s.now()
	if current.UID != resolution.UID || current.ResourceVersion != resolution.ResourceVersion ||
		!current.DeletionTimestamp.IsZero() || !now.Before(spec.ExpiresAt.Time) {
		return nil
	}
	// Bracket the final grant read with the same policy generation.
	valid, err = s.resolutionPolicyMatches(ctx, request, spec)
	if !valid || err != nil {
		return err
	}

	request.Status.Resolution = &api.ActionResolutionRecord{
		ResolutionUID: resolution.UID, ClaimUID: claim.UID, Epoch: spec.Epoch,
		ObservedResourceVersion: target.ResourceVersion, AuditReference: spec.AuditReference, ResolvedAt: metav1.NewTime(now),
	}
	if err := s.store.UpdateRequest(ctx, request); err != nil {
		return fmt.Errorf("commit action resolution: %w", err)
	}
	return s.release(ctx, request)
}

func (s *Service) resolutionPolicyMatches(ctx context.Context, request *api.ActionRequest, spec api.ActionResolutionSpec) (bool, error) {
	policy, err := s.store.Policy(ctx, request.Namespace)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read policy for action resolution: %w", err)
	}
	return policy.UID == spec.PolicyUID && policy.Generation == spec.PolicyGeneration &&
		policy.DeletionTimestamp.IsZero() && policy.Spec.ClusterID == request.Spec.ClusterID &&
		slices.Contains(policy.Spec.AllowedTargets, request.Spec.TargetName), nil
}

func resolutionEligible(request *api.ActionRequest) bool {
	return request.Status.Phase == phaseUnknown ||
		(request.Status.Phase == phaseApplied && request.Status.ResourceVerification == verificationNotVerified)
}
