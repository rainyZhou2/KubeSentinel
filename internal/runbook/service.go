package runbook

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

var (
	ErrAlreadyExists     = errors.New("run already exists")
	ErrIdentityCollision = errors.New("event identity belongs to a different run")
	ErrInvalidRun        = errors.New("run identity, pinned plan, or checkpoint is invalid")
)

type Store interface {
	GetPolicy(context.Context, string) (*api.ReliabilityPolicy, error)
	GetTemplate(context.Context, string, string) (*api.Runbook, error)
	GetRun(context.Context, string, string) (*api.RunbookRun, error)
	CreateRun(context.Context, *api.RunbookRun) error
	UpdateRunStatus(context.Context, *api.RunbookRun) error
}

type TargetReader interface {
	ObserveTarget(context.Context, api.TargetRef) (api.RunbookObservation, error)
}

type ActionStore interface {
	GetAction(context.Context, string, string) (*api.ActionRequest, error)
	CreateAction(context.Context, *api.ActionRequest) error
}

type Service struct {
	namespace string
	clusterID string
	store     Store
	reader    TargetReader
	actions   ActionStore
	now       func() time.Time
}

func New(namespace, clusterID string, store Store, reader TargetReader, now func() time.Time) *Service {
	return &Service{namespace: namespace, clusterID: clusterID, store: store, reader: reader, now: now}
}

func NewWithActions(namespace, clusterID string, store Store, reader TargetReader, actions ActionStore, now func() time.Time) *Service {
	service := New(namespace, clusterID, store, reader, now)
	service.actions = actions
	return service
}

func Name(source, id string) string {
	digest := sha256.Sum256([]byte(source + "\x00" + id))
	return "run-" + hex.EncodeToString(digest[:20])
}

func (s *Service) Consume(ctx context.Context, event api.EventEnvelope) error {
	if event.SpecVersion != "1.0" || !s.targetInScope(event.Target) || !validEventType(event.Type) || !validEventKey(event.Source, event.ID) ||
		event.Rule == "" || len(event.Rule) > 64 || event.RuleVersion == "" || len(event.RuleVersion) > 64 ||
		event.Fingerprint == "" || len(event.Fingerprint) > 128 || event.ObservedAt.IsZero() {
		return errors.New("event is invalid for the configured Runbook scope")
	}
	name := Name(event.Source, event.ID)
	existing, err := s.store.GetRun(ctx, s.namespace, name)
	if err != nil {
		return fmt.Errorf("look up prior event consumption: %w", err)
	}
	if existing != nil {
		return matchesEvent(existing, event)
	}

	policy, err := s.store.GetPolicy(ctx, s.namespace)
	if err != nil {
		return fmt.Errorf("read reliability policy: %w", err)
	}
	if !s.matches(policy, event.Type, event.Rule) {
		return nil
	}
	template, err := s.store.GetTemplate(ctx, s.namespace, policy.Spec.RunbookRef)
	if err != nil {
		return fmt.Errorf("read Runbook template: %w", err)
	}
	if template == nil || template.Namespace != s.namespace || template.Name != policy.Spec.RunbookRef ||
		template.UID == "" || template.Generation < 1 || !template.DeletionTimestamp.IsZero() || !validTemplate(template.Spec) {
		return errors.New("the policy references an unavailable or invalid Runbook")
	}
	if plan := template.Spec.Remediation; plan != nil &&
		(event.Target.Kind != "Deployment" || event.Target.Name != plan.TargetName || event.Type == api.FaultRecovered) {
		return nil
	}
	hash, err := templateHash(template.Spec)
	if err != nil {
		return err
	}
	run := &api.RunbookRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: s.namespace, Name: name},
		Spec: api.RunbookRunSpec{
			EventID: event.ID, EventSource: event.Source, EventType: event.Type, EventFingerprint: event.Fingerprint,
			Rule: event.Rule, RuleVersion: event.RuleVersion, EventObservedAt: event.ObservedAt, Target: event.Target,
			Policy: api.RunbookObjectVersion{Name: policy.Name, UID: policy.UID, Generation: policy.Generation},
			Template: api.RunbookTemplateVersion{
				RunbookObjectVersion: api.RunbookObjectVersion{Name: template.Name, UID: template.UID, Generation: template.Generation},
				Version:              template.Spec.Version, Hash: hash,
			},
			DeadlineSeconds: template.Spec.DeadlineSeconds, Steps: slices.Clone(template.Spec.Steps),
			Remediation: template.Spec.Remediation.DeepCopy(),
		},
	}

	err = s.store.CreateRun(ctx, run)
	if !errors.Is(err, ErrAlreadyExists) {
		return err
	}
	existing, err = s.store.GetRun(ctx, s.namespace, name)
	if err != nil {
		return fmt.Errorf("read run after concurrent creation: %w", err)
	}
	return matchesEvent(existing, event)
}

func (s *Service) matches(policy *api.ReliabilityPolicy, eventType, rule string) bool {
	return policy != nil && policy.Namespace == s.namespace && policy.Name == api.NamespacePolicyName &&
		policy.UID != "" && policy.Generation > 0 && policy.DeletionTimestamp.IsZero() &&
		policy.Spec.Mode == api.PolicyRuleDriven && len(policy.Spec.EventTypes) <= 3 &&
		len(policy.Spec.Rules) <= 16 && len(validation.IsDNS1123Subdomain(policy.Spec.RunbookRef)) == 0 &&
		slices.Contains(policy.Spec.EventTypes, eventType) && slices.Contains(policy.Spec.Rules, rule)
}

func matchesEvent(run *api.RunbookRun, event api.EventEnvelope) error {
	if run == nil || run.Namespace != event.Target.Namespace || run.Name != Name(event.Source, event.ID) ||
		run.Spec.EventID != event.ID || run.Spec.EventSource != event.Source || run.Spec.EventType != event.Type ||
		run.Spec.Target != event.Target || run.Spec.Rule != event.Rule || run.Spec.RuleVersion != event.RuleVersion ||
		run.Spec.EventFingerprint != event.Fingerprint || !run.Spec.EventObservedAt.Equal(&event.ObservedAt) {
		return ErrIdentityCollision
	}
	return nil
}

func validEventKey(source, id string) bool {
	return source != "" && len(source) <= 512 && id != "" && len(id) <= 128 &&
		!strings.ContainsRune(source, 0) && !strings.ContainsRune(id, 0)
}

func validEventType(kind string) bool {
	return kind == api.FaultDetected || kind == api.RiskDetected || kind == api.FaultRecovered
}

func (s *Service) targetInScope(ref api.TargetRef) bool {
	return ref.Namespace == s.namespace && ref.Tenant == s.namespace && ref.ClusterID == s.clusterID &&
		ref.UID != "" && len(ref.UID) <= 128 && len(validation.IsDNS1123Subdomain(ref.Name)) == 0 &&
		supportedTarget(ref)
}

func supportedTarget(ref api.TargetRef) bool {
	switch ref.Kind {
	case "Deployment":
		return ref.APIVersion == "apps/v1"
	case "Pod", "PersistentVolumeClaim":
		return ref.APIVersion == "v1"
	}
	return false
}

func validTemplate(spec api.RunbookSpec) bool {
	if len(spec.Version) > 64 || len(validation.IsDNS1123Subdomain(spec.Version)) != 0 ||
		spec.DeadlineSeconds < 10 || len(spec.Steps) < 1 || len(spec.Steps) > 2 || spec.Steps[0] != api.InspectTarget {
		return false
	}
	if spec.Remediation != nil {
		return spec.DeadlineSeconds <= 3600 && len(spec.Steps) == 2 && spec.Steps[1] == api.ExecuteAction &&
			action.ValidRunbookPlan(spec.Remediation)
	}
	return spec.DeadlineSeconds <= 300 &&
		(len(spec.Steps) == 1 || spec.Steps[1] == api.VerifyResource)
}

func templateHash(spec api.RunbookSpec) (string, error) {
	input, err := json.Marshal(spec)
	if err != nil {
		return "", fmt.Errorf("encode pinned Runbook template: %w", err)
	}
	digest := sha256.Sum256(input)
	return hex.EncodeToString(digest[:]), nil
}
