package query

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	wire "github.com/rainyZhou2/KubeOperator/api/query/v1"
	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	appsv1 "k8s.io/api/apps/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	ErrNotFound      = errors.New("query record not found")
	ErrInvalidCursor = errors.New("query cursor is invalid")
)

type PageOptions struct {
	Limit  int
	Cursor string
}

type Service struct {
	clusterID string
	namespace string
	reader    client.Reader
	inventory observation.InventoryReader
}

func New(clusterID, namespace string, reader client.Reader) *Service {
	return &Service{clusterID: clusterID, namespace: namespace, reader: reader,
		inventory: kubernetes.InventoryReader{Reader: inventoryReader{Reader: reader}}}
}

func (s *Service) Namespace() string { return s.namespace }

func (s *Service) ListResources(ctx context.Context, opts PageOptions) (wire.Page[wire.Deployment], error) {
	var rows appsv1.DeploymentList
	if err := s.list(ctx, &rows, opts, "resources"); err != nil {
		return wire.Page[wire.Deployment]{}, err
	}
	return page(&rows, rows.Items, func(item appsv1.Deployment) (wire.Deployment, bool) {
		return s.projectDeployment(&item), item.Namespace == s.namespace
	}), nil
}

func (s *Service) Resource(ctx context.Context, name string) (wire.Deployment, error) {
	var item appsv1.Deployment
	if err := s.get(ctx, name, &item); err != nil {
		return wire.Deployment{}, err
	}
	return s.projectDeployment(&item), nil
}

func (s *Service) ListIncidents(ctx context.Context, opts PageOptions) (wire.Page[wire.Incident], error) {
	var rows api.IncidentList
	if err := s.list(ctx, &rows, opts, "incidents"); err != nil {
		return wire.Page[wire.Incident]{}, err
	}
	return page(&rows, rows.Items, func(item api.Incident) (wire.Incident, bool) {
		return projectIncident(&item), item.Namespace == s.namespace && s.targetInScope(item.Spec.Target)
	}), nil
}

func (s *Service) Incident(ctx context.Context, name string) (wire.Incident, error) {
	item, err := s.getIncident(ctx, name)
	if err != nil {
		return wire.Incident{}, err
	}
	return projectIncident(item), nil
}

func (s *Service) Analyze(ctx context.Context, name string) (wire.Analysis, error) {
	item, err := s.getIncident(ctx, name)
	if err != nil {
		return wire.Analysis{}, err
	}
	result := wire.Analysis{IncidentID: item.Name, Occurrence: item.Status.Occurrences,
		Quality: "Unknown", Candidates: []wire.Candidate{}}
	evidence := item.Status.Investigation
	if evidence == nil || evidence.Occurrence != result.Occurrence || evidence.ObservedAt.IsZero() {
		return result, nil
	}
	result.Quality = fallbackUnknown(string(evidence.Topology.Quality))
	result.ObservedAt = optionalTime(&evidence.ObservedAt)
	result.RuleVersion, result.Conclusion = evidence.Analysis.RuleVersion, evidence.Analysis.Conclusion
	for _, row := range evidence.Analysis.Candidates {
		candidate := wire.Candidate{Code: row.Code, ObservedSupport: row.ObservedSupport,
			SupportingPods: make([]string, 0, len(row.SupportingPods)), CounterEvidencePods: make([]string, 0, len(row.CounterEvidencePods))}
		for _, uid := range row.SupportingPods {
			candidate.SupportingPods = append(candidate.SupportingPods, string(uid))
		}
		for _, uid := range row.CounterEvidencePods {
			candidate.CounterEvidencePods = append(candidate.CounterEvidencePods, string(uid))
		}
		result.Candidates = append(result.Candidates, candidate)
	}
	return result, nil
}

func (s *Service) getIncident(ctx context.Context, name string) (*api.Incident, error) {
	var item api.Incident
	if err := s.get(ctx, name, &item); err != nil {
		return nil, err
	}
	if !s.targetInScope(item.Spec.Target) {
		return nil, ErrNotFound
	}
	return &item, nil
}

func (s *Service) ListEvents(ctx context.Context, opts PageOptions) (wire.Page[wire.Event], error) {
	var rows api.ReliabilityEventList
	if err := s.list(ctx, &rows, opts, "events"); err != nil {
		return wire.Page[wire.Event]{}, err
	}
	return page(&rows, rows.Items, func(item api.ReliabilityEvent) (wire.Event, bool) {
		event := item.Spec.Event
		return wire.Event{
			ID: event.ID, Type: event.Type, Rule: event.Rule, RuleVersion: event.RuleVersion,
			Fingerprint: event.Fingerprint, Target: projectTarget(event.Target), OccurredAt: event.Time.Time,
		}, item.Namespace == s.namespace && s.targetInScope(event.Target)
	}), nil
}

func (s *Service) Action(ctx context.Context, name string) (wire.Action, error) {
	var item api.ActionRequest
	if err := s.get(ctx, name, &item); err != nil {
		return wire.Action{}, err
	}
	if item.Spec.ClusterID != s.clusterID {
		return wire.Action{}, ErrNotFound
	}
	op, phase := item.Spec.Operation, item.Status.Phase
	if op == api.OperationScale {
		op = "DeploymentScale"
	}
	if phase == "" {
		phase = "Pending"
	}
	return wire.Action{
		ID: item.Name, Operation: op, Phase: phase, Reason: item.Status.Reason, Resolved: item.Status.Resolution != nil,
		ResourceVerification: fallbackUnknown(item.Status.ResourceVerification), BusinessVerification: fallbackUnknown(item.Status.BusinessVerification),
		Target:     s.ref("Deployment", item.Namespace, item.Spec.TargetName, string(item.Spec.TargetUID)),
		FinishedAt: optionalTime(item.Status.FinishedAt),
	}, nil
}

func (s *Service) Report(ctx context.Context) (wire.Report, error) {
	var item api.ReliabilityReport
	if err := s.get(ctx, api.NamespaceReportName, &item); err != nil {
		return wire.Report{}, err
	}
	if item.Spec.ClusterID != s.clusterID {
		return wire.Report{}, ErrNotFound
	}
	result := wire.Report{
		Namespace: item.Namespace, ClusterID: item.Spec.ClusterID, RuleVersion: item.Status.RuleVersion,
		ObservedAt: optionalTime(item.Status.ObservedAt), Truncated: item.Status.Truncated,
		Coverage: make([]wire.Coverage, 0, len(item.Status.Coverage)),
		Faults:   s.projectFindings(item.Namespace, item.Status.Faults), Risks: s.projectFindings(item.Namespace, item.Status.Risks),
	}
	for _, entry := range item.Status.Coverage {
		result.Coverage = append(result.Coverage, wire.Coverage(entry))
	}
	for _, entry := range item.Status.MetricAssessments {
		assessment := wire.MetricAssessment{Name: entry.Name, Version: entry.Version, Kind: entry.Kind,
			State: entry.State, Reason: entry.Reason, ActiveSince: optionalTime(entry.ActiveSince),
			DataThrough: optionalTime(entry.DataThrough), ShortBurnMilli: entry.ShortBurnMilli,
			LongBurnMilli: entry.LongBurnMilli, ExhaustionSeconds: entry.ExhaustionSeconds}
		if entry.Target != nil {
			target := s.ref(entry.Target.Kind, item.Namespace, entry.Target.Name, string(entry.Target.UID))
			assessment.Target = &target
		}
		result.MetricAssessments = append(result.MetricAssessments, assessment)
	}
	return result, nil
}

func (s *Service) targetInScope(ref api.TargetRef) bool {
	return ref.ClusterID == s.clusterID && ref.Namespace == s.namespace && ref.Tenant == s.namespace
}

func (s *Service) get(ctx context.Context, name string, target client.Object) error {
	if err := s.reader.Get(ctx, client.ObjectKey{Namespace: s.namespace, Name: name}, target); err != nil {
		return err
	}
	if target.GetNamespace() != s.namespace || target.GetName() != name {
		return ErrNotFound
	}
	return nil
}

type queryList interface {
	client.ObjectList
	metav1.ListInterface
}

func (s *Service) list(ctx context.Context, target queryList, opts PageOptions, collection string) error {
	if opts.Limit < 1 || opts.Limit > wire.MaxLimit {
		opts.Limit = wire.DefaultLimit
	}
	sum := sha256.Sum256([]byte(s.clusterID + "\x00" + s.namespace + "\x00" + collection))
	prefix := hex.EncodeToString(sum[:12]) + "."
	var cursor string
	if opts.Cursor != "" {
		var found bool
		cursor, found = strings.CutPrefix(opts.Cursor, prefix)
		if !found || cursor == "" || len(opts.Cursor) > wire.MaxCursorBytes {
			return ErrInvalidCursor
		}
	}
	if err := s.reader.List(ctx, target, client.InNamespace(s.namespace), client.Limit(opts.Limit), client.Continue(cursor)); err != nil {
		return err
	}
	if next := target.GetContinue(); next != "" {
		target.SetContinue(prefix + next)
	}
	return nil
}

func page[I, O any](meta metav1.ListInterface, rows []I, project func(I) (O, bool)) wire.Page[O] {
	result := wire.Page[O]{Items: make([]O, 0, len(rows)), NextCursor: meta.GetContinue(), ResourceVersion: meta.GetResourceVersion()}
	for _, row := range rows {
		if view, ok := project(row); ok {
			result.Items = append(result.Items, view)
		}
	}
	return result
}

func (s *Service) projectDeployment(item *appsv1.Deployment) wire.Deployment {
	desired := int32(1)
	if item.Spec.Replicas != nil {
		desired = *item.Spec.Replicas
	}
	return wire.Deployment{
		Target:          s.ref("Deployment", item.Namespace, item.Name, string(item.UID)),
		DesiredReplicas: desired, AvailableReplicas: item.Status.AvailableReplicas, Generation: item.Generation,
		ObservedGeneration: item.Status.ObservedGeneration, ResourceVersion: item.ResourceVersion,
	}
}

func projectIncident(item *api.Incident) wire.Incident {
	opened := item.Spec.Initial.DetectedAt.Time
	if opened.IsZero() {
		opened = item.CreationTimestamp.Time
	}
	phase := string(item.Status.Phase)
	if phase == "" {
		phase = "Unknown"
	}
	return wire.Incident{
		ID: item.Name, Target: projectTarget(item.Spec.Target), Phase: phase, Occurrences: item.Status.Occurrences,
		OpenedAt: opened, FinishedAt: optionalTime(item.Status.FinishedAt), Rule: item.Spec.Rule,
	}
}

func projectTarget(ref api.TargetRef) wire.Ref {
	return wire.Ref{Tenant: ref.Tenant, ClusterID: ref.ClusterID, Kind: ref.Kind, Namespace: ref.Namespace, Name: ref.Name, UID: string(ref.UID)}
}

func (s *Service) projectFindings(namespace string, source []api.ScanFinding) []wire.Finding {
	result := make([]wire.Finding, 0, len(source))
	for _, item := range source {
		result = append(result, wire.Finding{Code: item.Code, ObservedSince: optionalTime(item.ObservedSince),
			Target: s.ref(item.Target.Kind, namespace, item.Target.Name, string(item.Target.UID))})
	}
	return result
}

func (s *Service) ref(kind, namespace, name, uid string) wire.Ref {
	return wire.Ref{Tenant: namespace, ClusterID: s.clusterID, Kind: kind, Namespace: namespace, Name: name, UID: uid}
}

func fallbackUnknown(state string) string {
	if state == "" {
		return "Unknown"
	}
	return state
}

func optionalTime(value *metav1.Time) *time.Time {
	if value == nil || value.IsZero() {
		return nil
	}
	return &value.Time
}
