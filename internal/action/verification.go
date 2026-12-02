package action

import (
	"context"
	"errors"
	"fmt"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	sliSegment           = 30 * time.Second
	sliIngestionGrace    = 15 * time.Second
	sliVerificationGrace = 2 * time.Minute
)

func (s *Service) verify(ctx context.Context, request *api.ActionRequest) (time.Duration, error) {
	resourceBefore, businessBefore := request.Status.ResourceVerification, request.Status.BusinessVerification
	resourceAfter, resourceErr := s.verifyResource(ctx, request)
	businessAfter, businessErr := s.verifyBusiness(ctx, request)
	if resourceBefore != request.Status.ResourceVerification || businessBefore != request.Status.BusinessVerification {
		if err := s.store.UpdateRequest(ctx, request); err != nil {
			return 0, errors.Join(resourceErr, businessErr, fmt.Errorf("record action verification: %w", err))
		}
	}
	var releaseErr error
	switch request.Status.ResourceVerification {
	case verificationVerified:
		releaseErr = s.release(ctx, request)
	case verificationNotVerified:
		releaseErr = s.resolve(ctx, request)
	}
	if resourceAfter > 0 && (businessAfter == 0 || resourceAfter < businessAfter) {
		businessAfter = resourceAfter
	}
	return businessAfter, errors.Join(resourceErr, businessErr, releaseErr)
}

func (s *Service) verifyResource(ctx context.Context, request *api.ActionRequest) (time.Duration, error) {
	status := &request.Status
	if status.ResourceVerification == verificationVerified || status.ResourceVerification == verificationNotVerified {
		return 0, nil
	}
	if status.FinishedAt == nil || !s.now().Before(status.FinishedAt.Add(verificationWindow)) {
		status.ResourceVerification = verificationNotVerified
		return 0, nil
	}
	spec := request.Spec
	var verified bool
	var err error
	if spec.Operation == api.OperationRollback {
		if s.rollback == nil || spec.Rollback == nil {
			return recheck, nil
		}
		verified, err = s.rollback.Verify(ctx, request.Namespace, spec.TargetName, spec.TargetUID, *spec.Rollback)
	} else {
		verified, err = s.target.Verify(ctx, request.Namespace, spec.TargetName, spec.TargetUID, spec.Replicas)
	}
	if err == nil && verified {
		status.ResourceVerification = verificationVerified
		if spec.Runbook != nil {
			at := metav1.NewTime(s.now().UTC().Truncate(time.Second))
			status.ResourceVerifiedAt = &at
		}
		return 0, nil
	}
	return recheck, err
}

func validBusinessPolicy(policy *api.BusinessSLIPolicy) bool {
	return policy != nil && policy.WindowSeconds >= 60 && policy.WindowSeconds <= 600 && policy.WindowSeconds%30 == 0 &&
		policy.MinRequests > 0 && policy.MaxErrorRateBPS >= 0 && policy.MaxErrorRateBPS <= 10000 && policy.MaxP95Millis > 0
}

func (s *Service) verifyBusiness(ctx context.Context, request *api.ActionRequest) (time.Duration, error) {
	status := &request.Status
	if status.BusinessVerification != verificationPending {
		return 0, nil
	}
	policy := status.BusinessPolicy
	if s.business == nil || !validBusinessPolicy(policy) || status.ApplyStartedAt == nil || status.FinishedAt == nil {
		status.BusinessVerification = phaseUnknown
		return 0, nil
	}
	window := time.Duration(policy.WindowSeconds) * time.Second
	lookback := window + sliSegment
	baselineEnd := status.ApplyStartedAt.Time
	baselineStart := baselineEnd.Add(-lookback)
	postStart := status.FinishedAt.Add(time.Second)
	if request.Spec.Runbook != nil {
		if status.ResourceVerification == verificationPending {
			return 0, nil
		}
		if !hasResourceVerificationTime(status) {
			status.BusinessVerification = phaseUnknown
			return 0, nil
		}
		postStart = status.ResourceVerifiedAt.Add(time.Second)
	}
	postEnd := postStart.Add(lookback)
	now := s.now()
	if waiting := postEnd.Add(sliIngestionGrace).Sub(now); waiting > 0 {
		return waiting, nil
	}

	spec := request.Spec
	baseline, baseErr := s.business.Observe(ctx, request.Namespace, spec.TargetName, spec.TargetUID, baselineStart, baselineEnd)
	post, postErr := s.business.Observe(ctx, request.Namespace, spec.TargetName, spec.TargetUID, postStart, postEnd)
	if !validEvidence(baseline, policy, baselineStart, baselineEnd) {
		baseline = nil
	}
	if !validEvidence(post, policy, postStart, postEnd) {
		post = nil
	}
	if baseErr == nil && postErr == nil && baseline != nil && post != nil {
		status.BusinessEvidence = &api.BusinessSLIEvidence{Baseline: baseline, PostAction: post}
		switch {
		case !meetsSLO(post, policy):
			status.BusinessVerification = "NotRecovered"
		case !meetsSLO(baseline, policy):
			status.BusinessVerification = "Recovered"
		default:
			status.BusinessVerification = "Healthy"
		}
		return 0, nil
	}
	if !now.Before(postEnd.Add(sliVerificationGrace)) {
		status.BusinessVerification = phaseUnknown
		if baseline != nil || post != nil {
			status.BusinessEvidence = &api.BusinessSLIEvidence{Baseline: baseline, PostAction: post}
		}
		return 0, nil
	}
	return recheck, errors.Join(baseErr, postErr)
}

func hasResourceVerificationTime(status *api.ActionRequestStatus) bool {
	return status.ResourceVerification == verificationVerified && status.ResourceVerifiedAt != nil &&
		status.FinishedAt != nil && !status.ResourceVerifiedAt.Before(status.FinishedAt)
}

func HasVerifiedNonRecovery(status *api.ActionRequestStatus) bool {
	policy := status.BusinessPolicy
	if status.Phase != phaseApplied || status.BusinessVerification != "NotRecovered" ||
		!hasResourceVerificationTime(status) || !validBusinessPolicy(policy) || status.BusinessEvidence == nil || status.ApplyStartedAt == nil {
		return false
	}
	lookback := time.Duration(policy.WindowSeconds)*time.Second + sliSegment
	baselineEnd := status.ApplyStartedAt.Time
	start := status.ResourceVerifiedAt.Add(time.Second)
	post := status.BusinessEvidence.PostAction
	return validEvidence(status.BusinessEvidence.Baseline, policy, baselineEnd.Add(-lookback), baselineEnd) &&
		validEvidence(post, policy, start, start.Add(lookback)) && !meetsSLO(post, policy)
}

func validEvidence(evidence *api.SLIWindow, policy *api.BusinessSLIPolicy, start, end time.Time) bool {
	return evidence != nil && !evidence.Start.Time.Before(start) && !evidence.End.After(end) &&
		evidence.End.Sub(evidence.Start.Time) >= time.Duration(policy.WindowSeconds)*time.Second &&
		evidence.Requests >= policy.MinRequests && evidence.ErrorRateBPS >= 0 &&
		evidence.ErrorRateBPS <= 10000 && evidence.P95Millis >= 0
}

func meetsSLO(window *api.SLIWindow, policy *api.BusinessSLIPolicy) bool {
	return window.ErrorRateBPS <= policy.MaxErrorRateBPS && window.P95Millis <= policy.MaxP95Millis
}
