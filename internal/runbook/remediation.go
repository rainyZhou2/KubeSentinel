package runbook

import (
	"context"
	"errors"
	"fmt"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const actionRecheck = 5 * time.Second

func (s *Service) executeAction(ctx context.Context, run *api.RunbookRun, deadline time.Time) (time.Duration, error) {
	now := s.now().UTC().Truncate(time.Second)
	if s.actions == nil {
		return s.review(ctx, run, "RunbookActionsDisabled", now)
	}
	if run.UID == "" {
		return 0, ErrInvalidRun
	}
	template, err := s.store.GetTemplate(ctx, run.Namespace, run.Spec.Template.Name)
	if err != nil {
		return 0, fmt.Errorf("recheck remediation template: %w", err)
	}
	if !action.RunbookTemplateMatches(run, template) {
		return s.review(ctx, run, "AuthorizationRevoked", now)
	}

	observeCtx, cancel := context.WithTimeout(ctx, min(observationTimeout, deadline.Sub(now)))
	observed, err := s.reader.ObserveTarget(observeCtx, run.Spec.Target)
	cancel()
	if err != nil {
		return 0, fmt.Errorf("observe remediation target: %w", err)
	}
	now = s.now().UTC().Truncate(time.Second)
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if !now.Before(deadline) {
		return s.review(ctx, run, "DeadlineExceeded", now)
	}
	if observed.State == api.TargetChanged {
		return s.review(ctx, run, "TargetIdentityChanged", now)
	}

	before := run.DeepCopy().Status
	primary := run.Status.Action
	if primary == nil {
		if run.Spec.EventObservedAt.IsZero() || run.Spec.EventObservedAt.After(now.Add(5*time.Second)) ||
			!now.Before(run.Spec.EventObservedAt.Add(time.Duration(run.Spec.DeadlineSeconds)*time.Second)) {
			return s.review(ctx, run, "EventEvidenceExpired", now)
		}
		if run.Spec.EventType == api.FaultDetected && observed.State == api.TargetReady {
			return s.review(ctx, run, "FaultNoLongerObserved", now)
		}
		if !actionableObservation(observed) || (run.Spec.EventType == api.RiskDetected && observed.State != api.TargetReady) {
			setPhase(run, api.RunbookWaitingObservation, "WaitingForActionTarget", now)
			return s.waitForAction(ctx, run, before, deadline, now)
		}
		run.Status.Action = newActionCheckpoint(run, api.RunbookPrimaryAction, observed.ResourceVersion)
		setPhase(run, api.RunbookWaitingApproval, "SubmittingAction", now)
		return time.Millisecond, s.store.UpdateRunStatus(ctx, run)
	}

	checkpoint, slot := primary, api.RunbookPrimaryAction
	if run.Status.Compensation != nil {
		checkpoint, slot = run.Status.Compensation, api.RunbookCompensation
	}
	expected := action.RunbookRequest(run, slot, checkpoint.ExpectedResourceVersion)
	if checkpoint.Name != expected.Name || checkpoint.ExpectedResourceVersion == "" {
		return 0, ErrInvalidRun
	}
	current, err := s.actions.GetAction(ctx, run.Namespace, expected.Name)
	if err != nil {
		return 0, fmt.Errorf("read submitted Runbook action: %w", err)
	}
	if current == nil {
		if checkpoint.UID != "" {
			return s.review(ctx, run, "ActionIdentityChanged", now)
		}
		err := s.actions.CreateAction(ctx, expected)
		if err != nil && !errors.Is(err, ErrAlreadyExists) {
			return 0, fmt.Errorf("submit Runbook action: %w", err)
		}
		return time.Millisecond, nil
	}
	if !action.MatchesRunbookRequest(expected, current) || (checkpoint.UID != "" && checkpoint.UID != current.UID) {
		return s.review(ctx, run, "ActionIdentityChanged", now)
	}
	checkpoint.UID = current.UID
	recordAction(checkpoint, current.Status)
	if checkpoint.BusinessVerification != "" {
		run.Status.BusinessVerification = api.TargetState(checkpoint.BusinessVerification)
	}

	switch checkpoint.Phase {
	case "":
		setPhase(run, api.RunbookWaitingApproval, "WaitingForActionApproval", now)
	case "Applying":
		setPhase(run, api.RunbookWaitingVerification, "ActionInProgress", now)
	case "Applied":
		if checkpoint.ResourceVerification == "NotVerified" {
			return s.review(ctx, run, "ActionResourceNotVerified", now)
		}
		if checkpoint.ResourceVerification != "Verified" || checkpoint.BusinessVerification == "Pending" {
			setPhase(run, api.RunbookWaitingVerification, "WaitingForActionVerification", now)
			break
		}
		switch checkpoint.BusinessVerification {
		case "Healthy", "Recovered":
			phase := api.RunbookSucceeded
			reason := "ActionVerified"
			if slot == api.RunbookCompensation {
				phase, reason = api.RunbookCompensated, "CompensationVerified"
			}
			run.Status.Results = append(run.Status.Results, api.RunbookStepResult{
				Step: api.ExecuteAction, Attempt: 1, ObservedAt: metav1.NewTime(now), Observation: observed,
			})
			run.Status.NextStep++
			finish(run, phase, reason, now)
			return 0, s.store.UpdateRunStatus(ctx, run)
		case "NotRecovered":
			if slot != api.RunbookPrimaryAction || run.Spec.Remediation.Compensation == nil {
				return s.review(ctx, run, "BusinessNotRecovered", now)
			}
			if !action.HasVerifiedNonRecovery(&current.Status) {
				return s.review(ctx, run, "BusinessVerificationUnknown", now)
			}
			if !actionableObservation(observed) {
				return s.review(ctx, run, "ObservationUnconfirmed", now)
			}
			run.Status.Compensation = newActionCheckpoint(run, api.RunbookCompensation, observed.ResourceVersion)
			setPhase(run, api.RunbookWaitingApproval, "SubmittingCompensation", now)
			return time.Millisecond, s.store.UpdateRunStatus(ctx, run)
		default:
			return s.review(ctx, run, "BusinessVerificationUnknown", now)
		}
	case "Unknown":
		return s.review(ctx, run, "ActionEffectUnknown", now)
	case "Rejected", "Failed":
		return s.review(ctx, run, "ActionNotApplied", now)
	default:
		return s.review(ctx, run, "UnexpectedActionPhase", now)
	}

	return s.waitForAction(ctx, run, before, deadline, now)
}

func (s *Service) waitForAction(ctx context.Context, run *api.RunbookRun, before api.RunbookRunStatus, deadline, now time.Time) (time.Duration, error) {
	if !apiequality.Semantic.DeepEqual(before, run.Status) {
		if err := s.store.UpdateRunStatus(ctx, run); err != nil {
			return 0, err
		}
	}
	return min(actionRecheck, deadline.Sub(now)), nil
}

func actionableObservation(observed api.RunbookObservation) bool {
	return (observed.State == api.TargetReady || observed.State == api.TargetNotReady) &&
		observed.ResourceVersion != "" && len(observed.ResourceVersion) <= 128
}

func newActionCheckpoint(run *api.RunbookRun, slot api.RunbookActionSlot, resourceVersion string) *api.RunbookActionStatus {
	return &api.RunbookActionStatus{
		Name: action.RunbookRequest(run, slot, resourceVersion).Name, ExpectedResourceVersion: resourceVersion,
	}
}

func recordAction(checkpoint *api.RunbookActionStatus, status api.ActionRequestStatus) {
	checkpoint.Phase, checkpoint.Reason = status.Phase, status.Reason
	checkpoint.ResourceVerification = status.ResourceVerification
	checkpoint.BusinessVerification = status.BusinessVerification
}

func (s *Service) review(ctx context.Context, run *api.RunbookRun, reason string, now time.Time) (time.Duration, error) {
	var readErr error
	if s.actions != nil {
		checkpoint, slot := run.Status.Action, api.RunbookPrimaryAction
		if run.Status.Compensation != nil {
			checkpoint, slot = run.Status.Compensation, api.RunbookCompensation
		}
		if checkpoint != nil && checkpoint.UID != "" {
			snapshotCtx, cancel := context.WithTimeout(ctx, time.Second)
			current, err := s.actions.GetAction(snapshotCtx, run.Namespace, checkpoint.Name)
			cancel()
			if err != nil {
				readErr = fmt.Errorf("read linked action for manual review: %w", err)
			} else if action.MatchesRunbookRequest(action.RunbookRequest(run, slot, checkpoint.ExpectedResourceVersion), current) &&
				current.UID == checkpoint.UID {
				recordAction(checkpoint, current.Status)
				if checkpoint.BusinessVerification != "" {
					run.Status.BusinessVerification = api.TargetState(checkpoint.BusinessVerification)
				}
			}
		}
	}
	if run.Status.BusinessVerification == "Pending" {
		run.Status.BusinessVerification = api.TargetUnknown
	}
	finish(run, api.RunbookManualReview, reason, now)
	return 0, errors.Join(readErr, s.store.UpdateRunStatus(ctx, run))
}
