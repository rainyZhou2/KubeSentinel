package incident

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type Store interface {
	Get(ctx context.Context, namespace, name string) (*api.Incident, error)
	Ensure(context.Context, *api.Incident) error
	UpdateStatus(context.Context, *api.Incident) error
	Delete(context.Context, *api.Incident) error
}

type Config struct {
	Namespace      string
	ClusterID      string
	Retention      time.Duration
	Recheck        time.Duration
	UnavailableFor time.Duration
}

type Service struct {
	config Config
	source observation.DeploymentReader
	store  Store
	now    func() time.Time
}

func NewService(config Config, source observation.DeploymentReader, store Store, now func() time.Time) *Service {
	return &Service{config: config, source: source, store: store, now: now}
}

func (s *Service) DeploymentIncidentName(namespace, name string, uid types.UID) string {
	if namespace != s.config.Namespace || uid == "" {
		return ""
	}
	return Name(s.target(namespace, name, uid), detection.DeploymentAvailabilityRule)
}

func (s *Service) ReconcileDeployment(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.config.Namespace {
		return 0, nil
	}
	workload, err := s.source.ReadDeployment(ctx, namespace, name)
	if errors.Is(err, observation.ErrDeploymentNotFound) {
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("observe Deployment: %w", err)
	}
	if workload.Deleting {
		return 0, nil
	}
	now := s.now()
	finding := detection.DeploymentAvailability(workload, now, s.config.UnavailableFor)
	if finding.Outcome != detection.Firing {
		return finding.RecheckAfter, nil
	}
	ref := s.target(namespace, name, types.UID(workload.UID))
	if ref.UID == "" {
		return 0, errors.New("Deployment observation has no UID")
	}
	return 0, s.store.Ensure(ctx, &api.Incident{
		ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: Name(ref, detection.DeploymentAvailabilityRule)},
		Spec: api.IncidentSpec{
			Target: ref, Rule: detection.DeploymentAvailabilityRule, RuleVersion: detection.DeploymentAvailabilityVersion,
			Initial: api.Observation{
				DetectedAt:       metav1.NewTime(now.UTC()),
				UnavailableSince: metav1.NewTime(workload.AvailabilitySince.UTC()), Generation: workload.Generation,
				DesiredReplicas: workload.DesiredReplicas, AvailableReplicas: workload.AvailableReplicas, ResourceVersion: workload.ResourceVersion,
				MinimumUnavailableSeconds: int32(s.config.UnavailableFor / time.Second),
			},
		},
	})
}

func (s *Service) ReconcileIncident(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.config.Namespace {
		return 0, nil
	}
	record, err := s.store.Get(ctx, namespace, name)
	if err != nil || record == nil || !record.DeletionTimestamp.IsZero() {
		return 0, err
	}

	ref := record.Spec.Target
	if ref.UID == "" || ref.Namespace != namespace || ref != s.target(namespace, ref.Name, ref.UID) ||
		record.Spec.Rule != detection.DeploymentAvailabilityRule || name != Name(ref, record.Spec.Rule) {
		return 0, errors.New("Incident identity does not match the configured observation scope")
	}

	var nextObservation time.Duration
	if record.Status.Phase != api.IncidentClosed {
		current, readErr := s.assess(ctx, record)
		nextObservation = current.recheckAfter
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		before, occurrences := record.Status.Phase, record.Status.Occurrences
		now := s.now()
		if transition(record, current, now) {
			if err := recordEvents(record, before, occurrences, now); err != nil {
				return 0, errors.Join(readErr, err)
			}
			if err := s.store.UpdateStatus(ctx, record); err != nil {
				return 0, errors.Join(readErr, err)
			}
		}
		if readErr != nil {
			return 0, readErr
		}
	}
	return s.schedule(ctx, record, s.now(), nextObservation)
}

func (s *Service) assess(ctx context.Context, record *api.Incident) (assessment, error) {
	if record.Spec.RuleVersion != detection.DeploymentAvailabilityVersion {
		return assessment{reason: "UnsupportedRuleVersion", message: "The installed detector cannot evaluate this rule version."}, nil
	}

	ref := record.Spec.Target
	workload, err := s.source.ReadDeployment(ctx, ref.Namespace, ref.Name)
	switch {
	case errors.Is(err, observation.ErrDeploymentNotFound):
		return assessment{gone: true, reason: "TargetDeleted", message: "The Deployment no longer exists."}, nil
	case err != nil:
		return assessment{reason: "ObservationFailed", message: "The Kubernetes API could not supply a Deployment observation."}, fmt.Errorf("observe Incident target: %w", err)
	case workload.UID == "":
		return assessment{reason: "ObservationFailed", message: "The Deployment observation did not contain a UID."}, errors.New("Deployment observation has no UID")
	case types.UID(workload.UID) != ref.UID:
		return assessment{gone: true, reason: "TargetReplaced", message: "The Deployment name now identifies a different UID."}, nil
	case workload.Deleting:
		return assessment{reason: "TargetDeleting", message: "Deletion of the Deployment is in progress."}, nil
	default:
		finding := detection.DeploymentAvailability(workload, s.now(), s.config.UnavailableFor)
		return assessment{outcome: finding.Outcome, reason: finding.Reason, message: finding.Message, recheckAfter: finding.RecheckAfter}, nil
	}
}

func (s *Service) schedule(ctx context.Context, record *api.Incident, now time.Time, nextObservation time.Duration) (time.Duration, error) {
	delay := s.config.Recheck + time.Duration(rand.Int64N(int64(s.config.Recheck/5+1)))
	if nextObservation > 0 {
		delay = min(delay, nextObservation)
	}
	status := record.Status
	if len(status.Outbox.Pending) > 0 {
		return delay, nil
	}
	if status.FinishedAt == nil {
		return delay, nil
	}
	remaining := status.FinishedAt.Add(s.config.Retention).Sub(now)
	if status.Phase == api.IncidentClosed {
		if remaining <= 0 {
			return 0, s.store.Delete(ctx, record)
		}
		return remaining, nil
	}
	if status.Phase == api.IncidentResolved && meta.IsStatusConditionTrue(status.Conditions, availabilityCondition) {
		if remaining <= 0 {
			return 0, s.store.Delete(ctx, record)
		}
		return min(delay, remaining), nil
	}
	return delay, nil
}

func (s *Service) target(namespace, name string, uid types.UID) api.TargetRef {
	return api.TargetRef{
		Tenant: namespace, ClusterID: s.config.ClusterID, APIVersion: "apps/v1",
		Kind: "Deployment", Namespace: namespace, Name: name, UID: uid,
	}
}
