package reporting

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"github.com/rainyZhou2/KubeOperator/internal/prevention"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

const (
	maxFindings    = 64
	scanTimeout    = 6 * time.Second
	readyCondition = "Ready"
)

var ErrInvalidScope = errors.New("ReliabilityReport scope or interval does not match the configured shard")

type Store interface {
	Get(ctx context.Context, namespace, name string) (*api.ReliabilityReport, error)
	UpdateStatus(context.Context, *api.ReliabilityReport) error
}

type Service struct {
	namespace   string
	clusterID   string
	faultWindow time.Duration
	store       Store
	reader      observation.InventoryReader
	now         func() time.Time
}

func New(namespace, clusterID string, faultWindow time.Duration, store Store, reader observation.InventoryReader, now func() time.Time) *Service {
	return &Service{namespace: namespace, clusterID: clusterID, faultWindow: faultWindow, store: store, reader: reader, now: now}
}

func (s *Service) Reconcile(ctx context.Context, namespace, name string) (time.Duration, error) {
	if namespace != s.namespace || name != api.NamespaceReportName {
		return 0, nil
	}
	report, err := s.store.Get(ctx, namespace, name)
	if err != nil || report == nil || !report.DeletionTimestamp.IsZero() {
		return 0, err
	}
	interval := time.Duration(report.Spec.IntervalSeconds) * time.Second
	if report.Namespace != s.namespace || report.Name != name || report.Spec.ClusterID != s.clusterID || interval < 30*time.Second || interval > time.Hour {
		return 0, ErrInvalidScope
	}

	now := s.now()
	ready := meta.FindStatusCondition(report.Status.Conditions, readyCondition)
	if notifications := meta.FindStatusCondition(report.Status.Conditions, "EventsReady"); notifications != nil &&
		notifications.Reason == "OutboxFull" && report.Status.ObservedAt != nil {
		if err := recordEvents(report, report.Status.ObservedAt.Time, ready != nil && ready.Status == metav1.ConditionTrue); err != nil {
			if errors.Is(err, eventing.ErrOutboxFull) {
				return 2 * time.Second, nil
			}
			return 0, err
		}
		meta.RemoveStatusCondition(&report.Status.Conditions, "EventsReady")
		return 100 * time.Millisecond, s.store.UpdateStatus(ctx, report)
	}
	if next := report.Status.NextScanAt; next != nil && ready != nil && ready.ObservedGeneration == report.Generation && next.After(now) && next.Sub(now) <= interval {
		return next.Sub(now), nil
	}

	scanCtx, cancel := context.WithTimeout(ctx, scanTimeout)
	inventory, scanErr := s.reader.ReadInventory(scanCtx, s.clusterID, namespace, observation.InventoryOptions{})
	cancel()
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	now = s.now()
	observed := metav1.NewTime(now.UTC())
	next := metav1.NewTime(now.Add(interval).UTC())
	faults, faultsTruncated := formatFindings(detection.Baseline(inventory, now, s.faultWindow), namespace)
	risks, risksTruncated := formatFindings(prevention.Assess(inventory), namespace)
	report.Status = api.ReportStatus{
		RuleVersion: "namespace/v1", ObservedAt: &observed, NextScanAt: &next,
		Faults: faults, Risks: risks, Truncated: faultsTruncated || risksTruncated,
		Conditions: report.Status.Conditions,
		Outbox:     report.Status.Outbox,
	}
	for _, source := range inventory.Coverage {
		report.Status.Coverage = append(report.Status.Coverage, api.ReportCoverage{
			Kind: source.Kind, Quality: source.Quality, ResourceVersion: source.ResourceVersion,
		})
	}
	condition := metav1.Condition{
		Type: readyCondition, Status: metav1.ConditionTrue, Reason: "Scanned", Message: "The namespace sources were scanned.",
		ObservedGeneration: report.Generation, LastTransitionTime: observed,
	}
	for _, kind := range []string{"Deployment", "ReplicaSet", "Pod", "PersistentVolumeClaim"} {
		if !inventory.Complete(kind) {
			condition.Status = metav1.ConditionUnknown
			condition.Reason = "IncompleteCoverage"
			condition.Message = "At least one source is unavailable or exceeded the scan budget."
			break
		}
	}
	if condition.Status == metav1.ConditionTrue && report.Status.Truncated {
		condition.Status = metav1.ConditionUnknown
		condition.Reason = "FindingsTruncated"
		condition.Message = "The scan found more results than the report can retain."
	}
	meta.SetStatusCondition(&report.Status.Conditions, condition)
	if err := recordEvents(report, now, condition.Status == metav1.ConditionTrue); err != nil {
		reason := "DedupUnavailable"
		if errors.Is(err, eventing.ErrOutboxFull) {
			reason = "OutboxFull"
		}
		meta.SetStatusCondition(&report.Status.Conditions, metav1.Condition{
			Type: "EventsReady", Status: metav1.ConditionFalse, Reason: reason,
			Message: "The event outbox could not persist the new findings.", ObservedGeneration: report.Generation, LastTransitionTime: observed,
		})
		scanErr = errors.Join(scanErr, err)
	} else {
		meta.RemoveStatusCondition(&report.Status.Conditions, "EventsReady")
	}
	if err := s.store.UpdateStatus(ctx, report); err != nil {
		return 0, errors.Join(scanErr, err)
	}
	return interval, scanErr
}

func formatFindings(signals []observation.Signal, namespace string) ([]api.ScanFinding, bool) {
	slices.SortFunc(signals, func(a, b observation.Signal) int {
		return cmp.Or(cmp.Compare(a.Target.Kind, b.Target.Kind), cmp.Compare(a.Target.Name, b.Target.Name), cmp.Compare(a.Code, b.Code), cmp.Compare(a.Target.UID, b.Target.UID))
	})
	var findings []api.ScanFinding
	for _, signal := range signals {
		ref := signal.Target
		if ref.Namespace != namespace || ref.UID == "" {
			continue
		}
		if len(findings) == maxFindings {
			return findings, true
		}
		item := api.ScanFinding{Code: signal.Code, Target: api.ResourceIdentity{Kind: ref.Kind, Name: ref.Name, UID: types.UID(ref.UID)}}
		if !signal.Since.IsZero() {
			since := metav1.NewTime(signal.Since.UTC())
			item.ObservedSince = &since
		}
		findings = append(findings, item)
	}
	return findings, false
}
