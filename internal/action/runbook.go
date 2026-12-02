package action

import (
	"context"
	"fmt"
	"slices"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

type RunbookReader interface {
	GetRun(context.Context, string, string) (*api.RunbookRun, error)
	GetPolicy(context.Context, string) (*api.ReliabilityPolicy, error)
	GetTemplate(context.Context, string, string) (*api.Runbook, error)
}

func ValidRunbookPlan(plan *api.RunbookActionPlan) bool {
	if plan == nil || len(validation.IsDNS1123Subdomain(plan.TargetName)) != 0 {
		return false
	}
	if plan.Rollback == nil {
		return plan.Replicas > 0 && plan.Compensation == nil
	}
	if !validRunbookRollback(plan.Replicas, plan.Rollback) {
		return false
	}
	return plan.Compensation == nil || (validRunbookRollback(0, plan.Compensation) &&
		plan.Rollback.TemplateDigest != plan.Compensation.TemplateDigest)
}

func validRunbookRollback(replicas int32, intent *api.RollbackIntent) bool {
	return validOperation(api.ActionRequestSpec{Operation: api.OperationRollback, Replicas: replicas, Rollback: intent}) &&
		len(validation.IsDNS1123Subdomain(intent.ReplicaSetName)) == 0 && len(intent.ReplicaSetUID) <= 128
}

func RunbookRequest(run *api.RunbookRun, slot api.RunbookActionSlot, resourceVersion string) *api.ActionRequest {
	plan, target := run.Spec.Remediation, run.Spec.Target
	key := run.Name + ":" + string(slot)
	request := &api.ActionRequest{
		ObjectMeta: metav1.ObjectMeta{Namespace: run.Namespace},
		Spec: api.ActionRequestSpec{
			ClusterID: target.ClusterID, TargetName: target.Name, TargetUID: target.UID,
			ExpectedResourceVersion: resourceVersion, Replicas: plan.Replicas, IdempotencyKey: key,
			ExpiresAt: metav1.NewTime(run.CreationTimestamp.Add(time.Duration(run.Spec.DeadlineSeconds) * time.Second)),
			Runbook:   &api.RunbookActionRef{Name: run.Name, UID: run.UID, Slot: slot},
		},
	}
	if plan.Rollback != nil {
		request.Spec.Operation = api.OperationRollback
		request.Spec.Rollback = plan.Rollback
		if slot == api.RunbookCompensation {
			request.Spec.Rollback = plan.Compensation
			request.Spec.Runbook.ExpectedTemplateDigest = plan.Rollback.TemplateDigest
		} else if plan.Compensation != nil {
			request.Spec.Runbook.ExpectedTemplateDigest = plan.Compensation.TemplateDigest
		}
	}
	request.Name = NameForSpec(run.Namespace, request.Spec)
	return request
}

func MatchesRunbookRequest(expected, current *api.ActionRequest) bool {
	return current != nil && current.UID != "" && current.DeletionTimestamp.IsZero() &&
		current.Namespace == expected.Namespace && current.Name == expected.Name &&
		apiequality.Semantic.DeepEqual(expected.Spec, current.Spec)
}

func RunbookPolicyMatches(run *api.RunbookRun, policy *api.ReliabilityPolicy) bool {
	return policy != nil && policy.Name == api.NamespacePolicyName && policy.Namespace == run.Namespace &&
		policy.UID != "" && policy.UID == run.Spec.Policy.UID && policy.Generation > 0 &&
		policy.Generation == run.Spec.Policy.Generation && policy.DeletionTimestamp.IsZero() &&
		policy.Spec.Mode == api.PolicyRuleDriven && policy.Spec.RunbookRef == run.Spec.Template.Name &&
		slices.Contains(policy.Spec.EventTypes, run.Spec.EventType) && slices.Contains(policy.Spec.Rules, run.Spec.Rule)
}

func RunbookTemplateMatches(run *api.RunbookRun, template *api.Runbook) bool {
	spec := run.Spec
	return template != nil && template.Namespace == run.Namespace && template.Name == spec.Template.Name &&
		template.UID != "" && template.UID == spec.Template.UID && template.Generation > 0 &&
		template.Generation == spec.Template.Generation && template.DeletionTimestamp.IsZero() &&
		template.Spec.Version == spec.Template.Version && template.Spec.DeadlineSeconds == spec.DeadlineSeconds &&
		slices.Equal(template.Spec.Steps, spec.Steps) && apiequality.Semantic.DeepEqual(template.Spec.Remediation, spec.Remediation)
}

func (s *Service) authorizeRunbook(ctx context.Context, request *api.ActionRequest) (string, error) {
	origin := request.Spec.Runbook
	if origin == nil {
		return "", nil
	}
	if s.runbooks == nil {
		return "RunbookActionsDisabled", nil
	}
	run, err := s.runbooks.GetRun(ctx, request.Namespace, origin.Name)
	if err != nil {
		return "", fmt.Errorf("read authorizing RunbookRun: %w", err)
	}
	if !activeRunbook(run, request, s.now()) {
		return "RunbookAuthorizationRevoked", nil
	}
	template, err := s.runbooks.GetTemplate(ctx, request.Namespace, run.Spec.Template.Name)
	if err != nil {
		return "", fmt.Errorf("read authorizing Runbook template: %w", err)
	}
	if !RunbookTemplateMatches(run, template) {
		return "RunbookAuthorizationRevoked", nil
	}
	policy, err := s.runbooks.GetPolicy(ctx, request.Namespace)
	if err != nil {
		return "", fmt.Errorf("read authorizing ReliabilityPolicy: %w", err)
	}
	if !RunbookPolicyMatches(run, policy) {
		return "RunbookAuthorizationRevoked", nil
	}
	checkpoint := run.Status.Action
	if origin.Slot == api.RunbookCompensation {
		checkpoint = run.Status.Compensation
		if run.Spec.Remediation.Compensation == nil {
			return "InvalidRunbookBinding", nil
		}
		matches, err := s.compensationAuthorized(ctx, run, request)
		if err != nil {
			return "", err
		}
		if !matches {
			return "InvalidRunbookBinding", nil
		}
	} else if origin.Slot != api.RunbookPrimaryAction || run.Status.Compensation != nil {
		return "InvalidRunbookBinding", nil
	}
	if checkpoint == nil || checkpoint.Name != request.Name ||
		!MatchesRunbookRequest(RunbookRequest(run, origin.Slot, checkpoint.ExpectedResourceVersion), request) {
		return "InvalidRunbookBinding", nil
	}
	if checkpoint.UID == "" {
		return "RunbookRequestPending", nil
	}
	if checkpoint.UID != request.UID {
		return "InvalidRunbookBinding", nil
	}
	return "", nil
}

func activeRunbook(run *api.RunbookRun, request *api.ActionRequest, now time.Time) bool {
	origin, spec := request.Spec.Runbook, request.Spec
	if run == nil || run.UID == "" || run.UID != origin.UID || run.Name != origin.Name ||
		run.Namespace != request.Namespace || !run.DeletionTimestamp.IsZero() ||
		run.CreationTimestamp.IsZero() || run.CreationTimestamp.After(now.Add(5*time.Second)) ||
		run.Spec.DeadlineSeconds < 10 || run.Spec.DeadlineSeconds > 3600 ||
		!now.Before(run.CreationTimestamp.Add(time.Duration(run.Spec.DeadlineSeconds)*time.Second)) ||
		run.Spec.EventType != api.FaultDetected && run.Spec.EventType != api.RiskDetected ||
		!ValidRunbookPlan(run.Spec.Remediation) || run.Spec.Remediation.TargetName != spec.TargetName {
		return false
	}
	target := run.Spec.Target
	return target.Kind == "Deployment" && target.APIVersion == "apps/v1" &&
		target.Tenant == request.Namespace && target.Namespace == request.Namespace &&
		target.Name == spec.TargetName && target.UID == spec.TargetUID && target.ClusterID == spec.ClusterID &&
		slices.Equal(run.Spec.Steps, []api.RunbookStep{api.InspectTarget, api.ExecuteAction}) &&
		run.Status.NextStep == 1 && len(run.Status.Results) == 1 && run.Status.Results[0].Step == api.InspectTarget &&
		(run.Status.Phase == api.RunbookWaitingApproval || run.Status.Phase == api.RunbookWaitingVerification)
}

func (s *Service) compensationAuthorized(ctx context.Context, run *api.RunbookRun, compensation *api.ActionRequest) (bool, error) {
	primary := run.Status.Action
	if primary == nil || primary.UID == "" {
		return false, nil
	}
	expected := RunbookRequest(run, api.RunbookPrimaryAction, primary.ExpectedResourceVersion)
	current, err := s.store.Request(ctx, run.Namespace, expected.Name)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read primary action for compensation: %w", err)
	}
	if primary.Name != expected.Name || !MatchesRunbookRequest(expected, current) || current.UID != primary.UID ||
		current.Status.Epoch < 1 || !HasVerifiedNonRecovery(&current.Status) {
		return false, nil
	}
	spec := compensation.Spec
	claim, err := s.store.Claim(ctx, run.Namespace, ClaimName(run.Namespace, spec.ClusterID, spec.TargetUID))
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("read primary action conflict lock: %w", err)
	}
	if claim.UID == "" || claim.UID != current.Status.ClaimUID ||
		claim.Spec != (api.ScaleClaimSpec{ClusterID: spec.ClusterID, TargetName: spec.TargetName, TargetUID: spec.TargetUID}) ||
		!claim.DeletionTimestamp.IsZero() {
		return false, nil
	}
	if claim.Status.Epoch == current.Status.Epoch {
		return claimHeldBy(claim, current) || (claim.Status.HolderUID == "" && claim.Status.HolderName == ""), nil
	}
	return claim.Status.Epoch > 1 && claim.Status.Epoch-1 == current.Status.Epoch && claimHeldBy(claim, compensation), nil
}
