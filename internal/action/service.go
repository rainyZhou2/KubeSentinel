package action

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	phaseApplying = "Applying"
	phaseApplied  = "Applied"
	phaseFailed   = "Failed"
	phaseRejected = "Rejected"
	phasePlanned  = "Planned"
	phaseUnknown  = "Unknown"

	verificationPending     = "Pending"
	verificationVerified    = "Verified"
	verificationNotVerified = "NotVerified"

	manualScaleOwner   = "manual"
	maxRequestLifetime = time.Hour
	applyRecoveryDelay = 30 * time.Second
	verificationWindow = 10 * time.Minute
	recheck            = 5 * time.Second
)

type Target struct {
	UID             types.UID
	ResourceVersion string
	TemplateDigest  string
	Replicas        int32
	ScaleOwner      string
	Autoscaled      bool
}

type TargetClient interface {
	Inspect(ctx context.Context, namespace, name string) (Target, error)
	Observe(ctx context.Context, namespace, name string) (Target, error)
	Verify(ctx context.Context, namespace, name string, uid types.UID, replicas int32) (bool, error)
	Update(ctx context.Context, namespace, name string, target Target, replicas int32, dryRun bool) error
}

type RollbackClient interface {
	Inspect(context.Context, string, string, api.RollbackIntent) (Target, error)
	Update(context.Context, string, string, Target, api.RollbackIntent, bool, func(context.Context) error) error
	Verify(context.Context, string, string, types.UID, api.RollbackIntent) (bool, error)
}

type BusinessSLIClient interface {
	Observe(context.Context, string, string, types.UID, time.Time, time.Time) (*api.SLIWindow, error)
}

type Clients struct {
	Scale       TargetClient
	Rollback    RollbackClient
	BusinessSLI BusinessSLIClient
	Runbooks    RunbookReader
}

type Store interface {
	Request(ctx context.Context, namespace, name string) (*api.ActionRequest, error)
	Approval(ctx context.Context, namespace, name string) (*api.ActionApproval, error)
	Resolution(ctx context.Context, namespace, name string) (*api.ActionResolution, error)
	Policy(ctx context.Context, namespace string) (*api.ScalePolicy, error)
	Claim(ctx context.Context, namespace, name string) (*api.ScaleClaim, error)
	CreateClaim(ctx context.Context, claim *api.ScaleClaim) error
	UpdateClaim(ctx context.Context, claim *api.ScaleClaim) error
	UpdateRequest(ctx context.Context, request *api.ActionRequest) error
}

type Config struct {
	Namespace       string
	ClusterID       string
	Targets         []string
	RollbackTargets []string
}

type Service struct {
	config   Config
	store    Store
	target   TargetClient
	rollback RollbackClient
	business BusinessSLIClient
	runbooks RunbookReader
	now      func() time.Time
}

func New(config Config, store Store, clients Clients, now func() time.Time) *Service {
	config.Targets = slices.Clone(config.Targets)
	config.RollbackTargets = slices.Clone(config.RollbackTargets)
	return &Service{config: config, store: store, target: clients.Scale, rollback: clients.Rollback,
		business: clients.BusinessSLI, runbooks: clients.Runbooks, now: now}
}

func (s *Service) Reconcile(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.config.Namespace {
		return 0, nil
	}
	request, err := s.store.Request(ctx, namespace, name)
	if apierrors.IsNotFound(err) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("read action request: %w", err)
	}
	if request.Spec.ClusterID != s.config.ClusterID || !request.DeletionTimestamp.IsZero() {
		return 0, nil
	}

	switch request.Status.Phase {
	case phaseApplied:
		return s.verify(ctx, request)
	case phaseFailed, phaseRejected:
		return 0, s.release(ctx, request)
	case phaseUnknown:
		return 0, s.resolve(ctx, request)
	case phasePlanned:
		return 0, nil
	case phaseApplying:
		if started := request.Status.ApplyStartedAt; started != nil {
			if remaining := started.Add(applyRecoveryDelay).Sub(s.now()); remaining > 0 {
				return remaining, nil
			}
		}
		return 0, s.unknown(ctx, request, "ApplyOutcomeNotRecorded")
	case "":
		return s.pending(ctx, request)
	default:
		return 0, fmt.Errorf("unrecognized action phase %q", request.Status.Phase)
	}
}

func (s *Service) pending(ctx context.Context, request *api.ActionRequest) (time.Duration, error) {
	spec := request.Spec
	if request.Name != NameForSpec(request.Namespace, spec) || (spec.Runbook != nil && spec.DryRun) ||
		spec.TargetUID == "" || spec.ExpectedResourceVersion == "" || spec.IdempotencyKey == "" || !validOperation(spec) ||
		len(request.OwnerReferences) != 0 || len(request.Finalizers) != 0 {
		return 0, s.finish(ctx, request, phaseRejected, "InvalidIntent")
	}
	if !slices.Contains(s.config.Targets, spec.TargetName) ||
		(spec.Operation == api.OperationRollback && (s.rollback == nil || !slices.Contains(s.config.RollbackTargets, spec.TargetName))) {
		return 0, s.finish(ctx, request, phaseRejected, "TargetOutOfScope")
	}
	if !s.now().Before(spec.ExpiresAt.Time) || spec.ExpiresAt.After(request.CreationTimestamp.Add(maxRequestLifetime)) {
		return 0, s.finish(ctx, request, phaseRejected, "InvalidRequestDeadline")
	}

	policy, deadline, reason, err := s.authorize(ctx, request)
	if err != nil {
		return 0, err
	}
	switch reason {
	case "PolicyMissing", "ApprovalMissing", "RunbookRequestPending":
		return recheck, nil
	case "":
	default:
		return 0, s.finish(ctx, request, phaseRejected, reason)
	}

	target, reason, err := s.preflight(ctx, request, policy)
	if err != nil {
		return 0, err
	}
	if reason != "" {
		return 0, s.finish(ctx, request, phaseRejected, reason)
	}
	var claim *api.ScaleClaim
	if !spec.DryRun {
		claim, err = s.acquire(ctx, request, policy)
		if err != nil {
			return 0, err
		}
		if claim == nil {
			return recheck, nil
		}
	}
	dryCtx, cancel := context.WithTimeout(ctx, deadline.Sub(s.now()))
	err = s.submit(dryCtx, request, target, true, nil)
	cancel()
	if err != nil {
		if rejectedWrite(err) || errors.Is(err, ErrRollbackDenied) {
			return 0, s.finish(ctx, request, phaseRejected, "DryRunRejected")
		}
		return 0, fmt.Errorf("dry-run action: %w", err)
	}
	if spec.DryRun {
		return 0, s.finish(ctx, request, phasePlanned, "DryRunAccepted")
	}

	started := metav1.NewTime(s.now())
	request.Status.Phase, request.Status.Epoch = phaseApplying, claim.Status.Epoch
	if spec.Runbook != nil {
		request.Status.ClaimUID = claim.UID
	}
	request.Status.ApplyStartedAt = &started
	if validBusinessPolicy(policy.Spec.BusinessSLI) {
		snapshot := *policy.Spec.BusinessSLI
		request.Status.BusinessPolicy = &snapshot
	}
	if err := s.store.UpdateRequest(ctx, request); err != nil {
		return 0, fmt.Errorf("record apply checkpoint: %w", err)
	}
	return s.apply(ctx, request, claim, policy)
}

func (s *Service) authorize(ctx context.Context, request *api.ActionRequest) (*api.ScalePolicy, time.Time, string, error) {
	if !s.now().Before(request.Spec.ExpiresAt.Time) {
		return nil, time.Time{}, "RequestExpired", nil
	}
	policy, err := s.store.Policy(ctx, request.Namespace)
	if apierrors.IsNotFound(err) {
		return nil, time.Time{}, "PolicyMissing", nil
	}
	if err != nil {
		return nil, time.Time{}, "", fmt.Errorf("read action policy: %w", err)
	}
	if !policy.DeletionTimestamp.IsZero() || !policy.Spec.Enabled || policy.Spec.ClusterID != s.config.ClusterID ||
		!slices.Contains(policy.Spec.AllowedTargets, request.Spec.TargetName) {
		return nil, time.Time{}, "PolicyDenied", nil
	}
	if request.Spec.DryRun {
		return policy, request.Spec.ExpiresAt.Time, "", nil
	}
	if reason, err := s.authorizeRunbook(ctx, request); reason != "" || err != nil {
		return nil, time.Time{}, reason, err
	}
	approval, err := s.store.Approval(ctx, request.Namespace, request.Name)
	if apierrors.IsNotFound(err) {
		return nil, time.Time{}, "ApprovalMissing", nil
	}
	if err != nil {
		return nil, time.Time{}, "", fmt.Errorf("read action approval: %w", err)
	}
	digest, err := Digest(request)
	if err != nil {
		return nil, time.Time{}, "", fmt.Errorf("digest action intent: %w", err)
	}
	spec := approval.Spec
	if !approval.DeletionTimestamp.IsZero() || len(approval.OwnerReferences) != 0 || len(approval.Finalizers) != 0 ||
		spec.RequestUID != request.UID || spec.RequestDigest != digest ||
		spec.PolicyUID != policy.UID || spec.PolicyGeneration != policy.Generation ||
		!s.now().Before(spec.ExpiresAt.Time) || spec.ExpiresAt.After(request.Spec.ExpiresAt.Time) {
		return nil, time.Time{}, "ApprovalInvalid", nil
	}
	currentPolicy, err := s.store.Policy(ctx, request.Namespace)
	if apierrors.IsNotFound(err) {
		return nil, time.Time{}, "PolicyMissing", nil
	}
	if err != nil {
		return nil, time.Time{}, "", fmt.Errorf("recheck action policy: %w", err)
	}
	if currentPolicy.UID != policy.UID || currentPolicy.Generation != policy.Generation || !currentPolicy.DeletionTimestamp.IsZero() {
		return nil, time.Time{}, "PolicyChanged", nil
	}
	if reason, err := s.authorizeRunbook(ctx, request); reason != "" || err != nil {
		return nil, time.Time{}, reason, err
	}
	return policy, spec.ExpiresAt.Time, "", nil
}

func (s *Service) preflight(ctx context.Context, request *api.ActionRequest, policy *api.ScalePolicy) (Target, string, error) {
	spec := request.Spec
	if spec.Operation == api.OperationRollback {
		return s.preflightRollback(ctx, request, policy)
	}
	target, err := s.target.Inspect(ctx, request.Namespace, spec.TargetName)
	if apierrors.IsNotFound(err) {
		return Target{}, "TargetNotFound", nil
	}
	if err != nil {
		return Target{}, "", fmt.Errorf("inspect scale target: %w", err)
	}
	switch {
	case target.UID != spec.TargetUID || target.ResourceVersion != spec.ExpectedResourceVersion:
		return Target{}, "TargetChanged", nil
	case target.ScaleOwner != manualScaleOwner || target.Autoscaled:
		return Target{}, "ScaleOwnershipDenied", nil
	case spec.Replicas <= target.Replicas || spec.Replicas > policy.Spec.MaxReplicas ||
		int64(spec.Replicas)-int64(target.Replicas) > int64(policy.Spec.MaxIncrease):
		return Target{}, "ReplicaBudgetDenied", nil
	default:
		return target, "", nil
	}
}

func (s *Service) apply(ctx context.Context, request *api.ActionRequest, claim *api.ScaleClaim, acquiredUnder *api.ScalePolicy) (time.Duration, error) {
	current, err := s.store.Claim(ctx, claim.Namespace, claim.Name)
	if err != nil {
		return 0, s.abort(ctx, request, "ClaimUnavailable", err)
	}
	if current.UID != claim.UID || current.Spec != claim.Spec || !current.DeletionTimestamp.IsZero() ||
		!claimHeldBy(current, request) || current.Status.Epoch != request.Status.Epoch {
		return 0, s.finish(ctx, request, phaseRejected, "ClaimLost")
	}
	latest, err := s.store.Request(ctx, request.Namespace, request.Name)
	if apierrors.IsNotFound(err) {
		return 0, nil
	}
	if err != nil {
		return 0, s.abort(ctx, request, "RequestUnavailable", err)
	}
	if latest.UID != request.UID || latest.ResourceVersion != request.ResourceVersion || !latest.DeletionTimestamp.IsZero() {
		return 0, nil
	}
	target, reason, err := s.preflight(ctx, request, acquiredUnder)
	if err != nil {
		return 0, s.abort(ctx, request, "TargetUnavailable", err)
	}
	if reason != "" {
		return 0, s.finish(ctx, request, phaseRejected, reason)
	}
	policy, deadline, reason, err := s.authorize(ctx, request)
	if err != nil {
		return 0, s.abort(ctx, request, "AuthorizationUnavailable", err)
	}
	if reason != "" {
		return 0, s.finish(ctx, request, phaseRejected, reason)
	}
	if policy.UID != acquiredUnder.UID || policy.Generation != acquiredUnder.Generation {
		return 0, s.finish(ctx, request, phaseRejected, "PolicyChanged")
	}
	applyDeadline := request.Status.ApplyStartedAt.Add(applyRecoveryDelay)
	if !s.now().Before(applyDeadline) {
		return 0, s.finish(ctx, request, phaseRejected, "ApplyWindowElapsed")
	}

	approvalDeadline := deadline
	if deadline.After(applyDeadline) {
		deadline = applyDeadline
	}
	applyCtx, cancel := context.WithTimeout(ctx, deadline.Sub(s.now()))
	var beforeWrite func(context.Context) error
	if request.Spec.Operation == api.OperationRollback {
		beforeWrite = func(ctx context.Context) error {
			return s.checkRollbackAuthorization(ctx, request, acquiredUnder, approvalDeadline)
		}
	}
	err = s.submit(applyCtx, request, target, false, beforeWrite)
	cancel()
	var blocked *rollbackAuthorizationError
	switch {
	case err == nil:
		return recheck, s.finish(ctx, request, phaseApplied, outcomeReason(request, "ScaleAccepted", "RollbackAccepted"))
	case errors.As(err, &blocked):
		return 0, s.abort(ctx, request, blocked.reason, blocked.cause)
	case errors.Is(err, ErrRollbackDenied):
		return 0, s.finish(ctx, request, phaseRejected, "RollbackPrerequisiteChanged")
	case rejectedWrite(err):
		return 0, s.finish(ctx, request, phaseFailed, "ConditionalWriteRejected")
	default:
		return 0, errors.Join(fmt.Errorf("action response uncertain: %w", err), s.unknown(ctx, request, outcomeReason(request, "ScaleResponseUncertain", "RollbackResponseUncertain")))
	}
}

func (s *Service) abort(ctx context.Context, request *api.ActionRequest, reason string, cause error) error {
	return errors.Join(cause, s.finish(ctx, request, phaseRejected, reason))
}

func (s *Service) finish(ctx context.Context, request *api.ActionRequest, phase, reason string) error {
	stamp := metav1.NewTime(s.now())
	request.Status.Phase, request.Status.Reason = phase, reason
	request.Status.FinishedAt = &stamp
	request.Status.BusinessVerification = phaseUnknown
	switch phase {
	case phaseApplied:
		request.Status.ResourceVerification = verificationPending
		if request.Status.BusinessPolicy != nil && s.business != nil {
			request.Status.BusinessVerification = verificationPending
		}
	case phaseUnknown:
		request.Status.ResourceVerification = phaseUnknown
	}
	if err := s.store.UpdateRequest(ctx, request); err != nil {
		return fmt.Errorf("record %s action: %w", phase, err)
	}
	if phase == phaseRejected || phase == phaseFailed {
		return s.release(ctx, request)
	}
	return nil
}

func (s *Service) unknown(ctx context.Context, request *api.ActionRequest, reason string) error {
	target, err := s.target.Observe(ctx, request.Namespace, request.Spec.TargetName)
	if err == nil && target.UID == request.Spec.TargetUID {
		request.Status.ObservedReplicas = &target.Replicas
		request.Status.ObservedResourceVersion = target.ResourceVersion
	}
	statusError := s.finish(ctx, request, phaseUnknown, reason)
	if err != nil && !apierrors.IsNotFound(err) {
		return errors.Join(statusError, fmt.Errorf("inspect uncertain action: %w", err))
	}
	return statusError
}

func rejectedWrite(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsNotFound(err) || apierrors.IsInvalid(err) ||
		apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err) || apierrors.IsBadRequest(err)
}

func (s *Service) acquire(ctx context.Context, request *api.ActionRequest, policy *api.ScalePolicy) (*api.ScaleClaim, error) {
	spec := api.ScaleClaimSpec{ClusterID: request.Spec.ClusterID, TargetName: request.Spec.TargetName, TargetUID: request.Spec.TargetUID}
	name := ClaimName(request.Namespace, spec.ClusterID, spec.TargetUID)
	claim, err := s.store.Claim(ctx, request.Namespace, name)
	if apierrors.IsNotFound(err) {
		claim = &api.ScaleClaim{ObjectMeta: metav1.ObjectMeta{Namespace: request.Namespace, Name: name}, Spec: spec}
		if err = s.store.CreateClaim(ctx, claim); err != nil {
			return nil, fmt.Errorf("initialize scale claim: %w", err)
		}
	} else if err != nil {
		return nil, fmt.Errorf("read scale claim: %w", err)
	}

	if claim.Spec != spec || !claim.DeletionTimestamp.IsZero() {
		return nil, errors.New("scale claim identity mismatch")
	}
	if claimHeldBy(claim, request) {
		return claim, nil
	}
	if claim.Status.HolderUID != "" || claim.Status.HolderName != "" {
		return nil, s.releaseCompletedHolder(ctx, claim)
	}
	if last := claim.Status.LastAppliedAt; last != nil && s.now().Before(last.Add(time.Duration(policy.Spec.CooldownSeconds)*time.Second)) {
		return nil, nil
	}
	if claim.Status.Epoch == math.MaxInt64 {
		return nil, errors.New("scale claim epoch exhausted")
	}
	claim.Status.Epoch++
	claim.Status.HolderUID, claim.Status.HolderName = request.UID, request.Name
	if err := s.store.UpdateClaim(ctx, claim); err != nil {
		return nil, fmt.Errorf("acquire scale claim: %w", err)
	}
	return claim, nil
}

func (s *Service) releaseCompletedHolder(ctx context.Context, claim *api.ScaleClaim) error {
	owner, err := s.store.Request(ctx, claim.Namespace, claim.Status.HolderName)
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read scale claim holder: %w", err)
	}
	if !claimHeldBy(claim, owner) || !owner.DeletionTimestamp.IsZero() {
		return nil
	}
	if resolutionEligible(owner) && owner.Status.Resolution != nil {
		return s.release(ctx, owner)
	}
	switch owner.Status.Phase {
	case phaseFailed, phaseRejected:
		return s.release(ctx, owner)
	case phaseApplied:
		if owner.Status.ResourceVerification == verificationVerified {
			return s.release(ctx, owner)
		}
	}
	return nil
}

func (s *Service) release(ctx context.Context, request *api.ActionRequest) error {
	spec := request.Spec
	claim, err := s.store.Claim(ctx, request.Namespace, ClaimName(request.Namespace, spec.ClusterID, spec.TargetUID))
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read scale claim for release: %w", err)
	}
	if !claimHeldBy(claim, request) {
		return nil
	}
	if claim.Spec.ClusterID != spec.ClusterID || claim.Spec.TargetUID != spec.TargetUID || claim.Spec.TargetName != spec.TargetName {
		return errors.New("scale claim identity mismatch")
	}
	var cooldownFrom *metav1.Time
	switch {
	case resolutionEligible(request):
		resolution := request.Status.Resolution
		if resolution == nil || resolution.ClaimUID != claim.UID ||
			resolution.Epoch != request.Status.Epoch || claim.Status.Epoch < resolution.Epoch {
			return nil
		}
		cooldownFrom = &resolution.ResolvedAt
	case request.Status.Phase == phaseApplied:
		if request.Status.FinishedAt == nil {
			return errors.New("applied action has no completion timestamp")
		}
		cooldownFrom = request.Status.FinishedAt
	}
	if last := claim.Status.LastAppliedAt; cooldownFrom != nil && (last == nil || cooldownFrom.After(last.Time)) {
		claim.Status.LastAppliedAt = cooldownFrom
	}
	claim.Status.HolderUID, claim.Status.HolderName = "", ""
	if err := s.store.UpdateClaim(ctx, claim); err != nil {
		return fmt.Errorf("release scale claim: %w", err)
	}
	return nil
}

func claimHeldBy(claim *api.ScaleClaim, request *api.ActionRequest) bool {
	return claim.Status.HolderUID == request.UID && claim.Status.HolderName == request.Name
}
