package runbook

import (
	"context"
	"errors"
	"fmt"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	maxAttempts        = 3
	observationTimeout = 3 * time.Second
)

func (s *Service) Reconcile(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.namespace {
		return 0, nil
	}
	run, err := s.store.GetRun(ctx, namespace, name)
	if err != nil || run == nil || !run.DeletionTimestamp.IsZero() || terminal(run.Status.Phase) {
		return 0, err
	}
	if !s.validRun(run, name) {
		return 0, ErrInvalidRun
	}

	now := s.now().UTC().Truncate(time.Second)
	if run.Status.StartedAt == nil {
		started := metav1.NewTime(now)
		run.Status.StartedAt = &started
	}
	if run.Spec.Remediation == nil || run.Status.BusinessVerification == "" {
		run.Status.BusinessVerification = api.TargetUnknown
	}
	deadline := run.CreationTimestamp.Add(time.Duration(run.Spec.DeadlineSeconds) * time.Second)
	if run.CreationTimestamp.IsZero() || run.CreationTimestamp.After(now.Add(5*time.Second)) {
		finish(run, api.RunbookManualReview, "UntrustedClock", now)
		return 0, s.store.UpdateRunStatus(ctx, run)
	}
	if !deadline.After(now) {
		if run.Status.Action != nil {
			return s.review(ctx, run, "DeadlineExceeded", now)
		}
		finish(run, api.RunbookFailed, "DeadlineExceeded", now)
		return 0, s.store.UpdateRunStatus(ctx, run)
	}

	policy, err := s.store.GetPolicy(ctx, namespace)
	if err != nil {
		return 0, fmt.Errorf("recheck Runbook policy: %w", err)
	}
	if !s.matches(policy, run.Spec.EventType, run.Spec.Rule) || policy.UID != run.Spec.Policy.UID ||
		policy.Generation != run.Spec.Policy.Generation || policy.Spec.RunbookRef != run.Spec.Template.Name {
		return s.review(ctx, run, "AuthorizationRevoked", now)
	}
	if next := run.Status.NextAttemptAt; next != nil && next.After(now) && next.Sub(now) <= 10*time.Second {
		return min(next.Sub(now), deadline.Sub(now)), nil
	}

	step := run.Spec.Steps[run.Status.NextStep]
	if step == api.ExecuteAction {
		return s.executeAction(ctx, run, deadline)
	}
	attempt := int32(1)
	if previous := run.Status.LastAttempt; previous != nil {
		attempt = previous.Attempt + 1
	}
	observationCtx, cancel := context.WithTimeout(ctx, min(observationTimeout, deadline.Sub(now)))
	observed, readErr := s.reader.ObserveTarget(observationCtx, run.Spec.Target)
	cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	now = s.now().UTC().Truncate(time.Second)
	if !deadline.After(now) {
		finish(run, api.RunbookFailed, "DeadlineExceeded", now)
		return 0, errors.Join(readErr, s.store.UpdateRunStatus(ctx, run))
	}
	if readErr != nil || observed.State == "" {
		observed = api.RunbookObservation{State: api.TargetUnknown, Reason: "ObservationUnavailable"}
	}
	result := api.RunbookStepResult{Step: step, Attempt: attempt, ObservedAt: metav1.NewTime(now), Observation: observed}
	if observed.State == api.TargetChanged {
		run.Status.LastAttempt = &result
		finish(run, api.RunbookManualReview, "TargetIdentityChanged", now)
		return 0, s.store.UpdateRunStatus(ctx, run)
	}

	needsRetry := readErr != nil || (step == api.VerifyResource && observed.State != api.TargetReady)
	if needsRetry {
		run.Status.LastAttempt = &result
		if attempt >= maxAttempts {
			finish(run, api.RunbookManualReview, "ObservationUnconfirmed", now)
			return 0, errors.Join(readErr, s.store.UpdateRunStatus(ctx, run))
		}
		delay := min(5*time.Second*time.Duration(attempt), deadline.Sub(now))
		next := metav1.NewTime(now.Add(delay))
		run.Status.NextAttemptAt = &next
		setPhase(run, api.RunbookWaitingObservation, "WaitingForObservation", now)
		if err := s.store.UpdateRunStatus(ctx, run); err != nil {
			return 0, errors.Join(readErr, err)
		}
		return delay, readErr
	}

	run.Status.Results = append(run.Status.Results, result)
	run.Status.NextStep++
	run.Status.LastAttempt = nil
	run.Status.NextAttemptAt = nil
	if int(run.Status.NextStep) == len(run.Spec.Steps) {
		finish(run, api.RunbookSucceeded, "StepsCompleted", now)
		return 0, s.store.UpdateRunStatus(ctx, run)
	}
	setPhase(run, api.RunbookRunning, "StepCompleted", now)
	if err := s.store.UpdateRunStatus(ctx, run); err != nil {
		return 0, err
	}
	return time.Millisecond, nil
}

func (s *Service) validRun(run *api.RunbookRun, name string) bool {
	spec := run.Spec
	plan := api.RunbookSpec{Version: spec.Template.Version, DeadlineSeconds: spec.DeadlineSeconds, Steps: spec.Steps, Remediation: spec.Remediation}
	if run.Namespace != s.namespace || run.Name != name || name != Name(spec.EventSource, spec.EventID) ||
		!s.targetInScope(spec.Target) || !validEventKey(spec.EventSource, spec.EventID) || !validEventType(spec.EventType) ||
		spec.Policy.Name != api.NamespacePolicyName || spec.Policy.UID == "" || spec.Policy.Generation < 1 ||
		spec.Template.UID == "" || spec.Template.Generation < 1 || len(validation.IsDNS1123Subdomain(spec.Template.Name)) != 0 ||
		!validTemplate(plan) || int(run.Status.NextStep) != len(run.Status.Results) ||
		int(run.Status.NextStep) >= len(plan.Steps) {
		return false
	}
	phase := run.Status.Phase
	actionPhase := phase == api.RunbookWaitingApproval || phase == api.RunbookWaitingVerification
	if phase != "" && phase != api.RunbookPending && phase != api.RunbookRunning && phase != api.RunbookWaitingObservation && !actionPhase {
		return false
	}
	if spec.Remediation != nil && (spec.Target.Kind != "Deployment" || spec.Target.Name != spec.Remediation.TargetName || spec.EventType == api.FaultRecovered) {
		return false
	}
	if actionPhase != (run.Status.Action != nil) ||
		(actionPhase && (spec.Remediation == nil || run.Status.NextStep != 1)) ||
		(run.Status.Compensation != nil && (!actionPhase || spec.Remediation.Compensation == nil)) {
		return false
	}
	if last := run.Status.LastAttempt; last != nil &&
		(last.Step != plan.Steps[run.Status.NextStep] || last.Attempt < 1 || last.Attempt >= maxAttempts) {
		return false
	}
	hash, err := templateHash(plan)
	return err == nil && hash == spec.Template.Hash
}

func terminal(phase api.RunbookPhase) bool {
	return phase == api.RunbookSucceeded || phase == api.RunbookCompensated || phase == api.RunbookFailed || phase == api.RunbookManualReview
}

func finish(run *api.RunbookRun, phase api.RunbookPhase, reason string, now time.Time) {
	at := metav1.NewTime(now)
	run.Status.FinishedAt = &at
	run.Status.NextAttemptAt = nil
	setPhase(run, phase, reason, now)
}

func setPhase(run *api.RunbookRun, phase api.RunbookPhase, reason string, now time.Time) {
	run.Status.Phase, run.Status.Reason = phase, reason
	status := metav1.ConditionUnknown
	if phase == api.RunbookSucceeded || phase == api.RunbookCompensated {
		status = metav1.ConditionTrue
	} else if terminal(phase) {
		status = metav1.ConditionFalse
	}
	meta.SetStatusCondition(&run.Status.Conditions, metav1.Condition{
		Type: "Completed", Status: status, Reason: reason, Message: phaseMessage(reason),
		ObservedGeneration: run.Generation, LastTransitionTime: metav1.NewTime(now),
	})
}

func phaseMessage(reason string) string {
	switch reason {
	case "UntrustedClock":
		return "The run creation time is inconsistent with the worker clock."
	case "DeadlineExceeded":
		return "The run exceeded its execution deadline."
	case "AuthorizationRevoked":
		return "The pinned policy identity or generation is no longer authorized."
	case "TargetIdentityChanged":
		return "The target is missing, deleting, or has a different UID."
	case "ObservationUnconfirmed":
		return "The step exhausted its attempts without sufficient observation."
	case "WaitingForObservation":
		return "The step is waiting for its next observation attempt."
	case "WaitingForActionTarget":
		return "The action requires a current observation of the Deployment."
	case "StepCompleted":
		return "A step completed and its result was checkpointed."
	case "StepsCompleted":
		return "The pinned read-only steps completed."
	case "WaitingForActionApproval", "SubmittingAction", "SubmittingCompensation":
		return "The action requires its own approval before execution."
	case "ActionInProgress", "WaitingForActionVerification":
		return "The action service has not completed independent resource and business verification."
	case "ActionVerified", "CompensationVerified":
		return "The action service confirmed resource convergence and healthy business observations."
	case "ActionEffectUnknown":
		return "The effect of the submitted action is uncertain and requires manual review."
	default:
		return "The run status was updated."
	}
}
