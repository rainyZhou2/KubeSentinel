package reporting

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/eventing"
	"github.com/rainyZhou2/KubeOperator/internal/metricrules"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestScheduleAndCoveragePersistAcrossRestart(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	store := &memoryStore{record: &api.ReliabilityReport{
		ObjectMeta: metav1.ObjectMeta{Name: api.NamespaceReportName, Namespace: "prod", Generation: 1},
		Spec:       api.ReportSpec{ClusterID: "cluster", IntervalSeconds: 30},
	}}
	reader := &memoryInventory{}
	create := func() *Service {
		return New("prod", "cluster", 30*time.Second, store, reader, func() time.Time { return now })
	}
	service := create()
	if delay, err := service.Reconcile(ctx, "prod", api.NamespaceReportName); err != nil || delay != 30*time.Second || reader.calls != 1 {
		t.Fatalf("initial interval %s, scans %d, err %v", delay, reader.calls, err)
	}
	if store.record.Status.ObservedAt == nil || len(store.record.Status.Risks) != 1 || len(store.record.Status.Faults) != 1 {
		t.Fatalf("incomplete status %#v", store.record.Status)
	}
	service = create()
	now = now.Add(10 * time.Second)
	if delay, err := service.Reconcile(ctx, "prod", api.NamespaceReportName); err != nil || delay != 20*time.Second || reader.calls != 1 {
		t.Fatalf("restarted interval %s, scans %d, err %v", delay, reader.calls, err)
	}
	reader.err = errors.New("pod reader unavailable")
	now = now.Add(20 * time.Second)
	if _, err := service.Reconcile(ctx, "prod", api.NamespaceReportName); !errors.Is(err, reader.err) {
		t.Fatalf("failure was not surfaced: %v", err)
	}
	if c := store.record.Status.Conditions[0]; c.Status != metav1.ConditionUnknown || c.ObservedGeneration != 1 {
		t.Fatalf("missing partial coverage: %#v", store.record.Status)
	}
	if _, err := service.Reconcile(ctx, "other", api.NamespaceReportName); err != nil || reader.calls != 2 {
		t.Fatalf("out of scope scan: %v, %d", err, reader.calls)
	}
	farFuture := metav1.NewTime(now.Add(time.Hour))
	store.record.Status.NextScanAt = &farFuture
	reader.err = nil
	if delay, err := service.Reconcile(ctx, "prod", api.NamespaceReportName); err != nil || delay != 30*time.Second || reader.calls != 3 {
		t.Fatalf("stale clock deadline deferred the scan: delay %s, scans %d, err %v", delay, reader.calls, err)
	}
}

type memoryInventory struct {
	calls int
	err   error
}

func (r *memoryInventory) ReadInventory(_ context.Context, cluster, namespace string, _ observation.InventoryOptions) (observation.Inventory, error) {
	r.calls++
	quality := observation.Complete
	var pods []observation.Pod
	if r.err != nil {
		quality = observation.Unknown
	} else {
		pods = []observation.Pod{{Ref: observation.Ref{Kind: "Pod", Namespace: namespace, Name: "pod", UID: "pod"}, CrashLoop: true}}
	}
	return observation.Inventory{
		ClusterID: cluster, Namespace: namespace,
		Coverage:    []observation.Coverage{{Kind: "Deployment", Quality: observation.Complete}, {Kind: "ReplicaSet", Quality: observation.Complete}, {Kind: "PersistentVolumeClaim", Quality: observation.Complete}, {Kind: "Pod", Quality: quality}},
		Pods:        pods,
		Deployments: []observation.Workload{{Ref: observation.Ref{Kind: "Deployment", Namespace: namespace, Name: "app", UID: "app"}, Deployment: observation.Deployment{DesiredReplicas: 1}}},
	}, r.err
}

type memoryStore struct{ record *api.ReliabilityReport }

func (s *memoryStore) Get(context.Context, string, string) (*api.ReliabilityReport, error) {
	return s.record.DeepCopyObject().(*api.ReliabilityReport), nil
}
func (s *memoryStore) UpdateStatus(_ context.Context, record *api.ReliabilityReport) error {
	s.record = record.DeepCopyObject().(*api.ReliabilityReport)
	return nil
}

func TestMetricAlertDeduplicatesThroughUnknownAndRearmsOnKnownRecovery(t *testing.T) {
	now := time.Unix(1800, 0)
	store := &memoryStore{record: &api.ReliabilityReport{
		ObjectMeta: metav1.ObjectMeta{Name: api.NamespaceReportName, Namespace: "prod", UID: "report", Generation: 1},
		Spec: api.ReportSpec{ClusterID: "cluster", IntervalSeconds: 30, MetricRules: []api.MetricRule{
			{Name: "request-budget", Version: "v1", TargetName: "app", SLO: &api.SLORule{
				ObjectiveBPS: 9900, ShortSeconds: 60, LongSeconds: 120, MinRequests: 100, ShortBurnMilli: 2000, LongBurnMilli: 2000,
			}},
		}},
	}}
	reader := &memoryInventory{err: errors.New("pod inventory unavailable")}
	metrics := &fixtureMetrics{bad: 10}
	for _, step := range []struct {
		unknown bool
		bad     int64
		state   string
		events  int
	}{
		{false, 10, "Firing", 1},
		{true, 0, "Unknown", 1},
		{false, 10, "Firing", 1},
		{false, 0, "Healthy", 1},
		{false, 10, "Firing", 2},
	} {
		metrics.unknown, metrics.bad = step.unknown, step.bad
		service := New("prod", "cluster", time.Minute, store, reader, func() time.Time { return now }).WithMetrics(metrics, metrics)
		if _, err := service.Reconcile(t.Context(), "prod", api.NamespaceReportName); !errors.Is(err, reader.err) {
			t.Fatalf("unexpected reconcile error: %v", err)
		}
		status := store.record.Status
		count := 0
		for _, event := range status.Outbox.Pending {
			if event.Rule == "metric.request-budget" {
				count++
				if event.Target.UID != "app" || event.Type != api.FaultDetected || event.RuleVersion != "v1" {
					t.Fatalf("unscoped metric alert: %+v", event)
				}
			}
		}
		if count != step.events || len(status.MetricAssessments) != 1 || status.MetricAssessments[0].State != step.state {
			t.Fatalf("got %d alerts and %+v, want %d and %s", count, status.MetricAssessments, step.events, step.state)
		}
		now = now.Add(30 * time.Second)
	}
}

type fixtureMetrics struct {
	unknown bool
	bad     int64
}

func (m *fixtureMetrics) Traffic(_ context.Context, _ observation.Ref, _, end time.Time) ([]metricrules.TrafficPoint, error) {
	if m.unknown {
		return nil, nil
	}
	result := make([]metricrules.TrafficPoint, 4)
	for i := range result {
		result[i] = metricrules.TrafficPoint{At: end.Add(time.Duration(i-3) * 30 * time.Second), Requests: 100, Errors: m.bad}
	}
	return result, nil
}
func (m *fixtureMetrics) Capacity(context.Context, observation.Ref, time.Time, time.Time) ([]metricrules.CapacityPoint, error) {
	return nil, nil
}

func TestMetricAlertFitsBesideAFullBaselineDeduplicationSet(t *testing.T) {
	now := time.Unix(1800, 0).UTC()
	report := &api.ReliabilityReport{
		ObjectMeta: metav1.ObjectMeta{Name: api.NamespaceReportName, Namespace: "prod", UID: "report"},
		Spec:       api.ReportSpec{ClusterID: "cluster", IntervalSeconds: 30},
	}
	for i := range 64 {
		report.Status.Faults = append(report.Status.Faults, api.ScanFinding{Code: "pod.crash_loop",
			Target: api.ResourceIdentity{Kind: "Pod", Name: fmt.Sprintf("pod-%d", i), UID: types.UID(fmt.Sprintf("pod-%d", i))}})
		report.Status.Risks = append(report.Status.Risks, api.ScanFinding{Code: "deployment.single_replica",
			Target: api.ResourceIdentity{Kind: "Deployment", Name: fmt.Sprintf("app-%d", i), UID: types.UID(fmt.Sprintf("app-%d", i))}})
	}
	if err := recordEvents(report, now, true); err != nil || len(report.Status.Outbox.Active) != 128 {
		t.Fatalf("unexpected baseline state: %d fingerprints, %v", len(report.Status.Outbox.Active), err)
	}
	report.Status.MetricAssessments = []api.MetricAssessment{{
		Name: "request-budget", Version: "v1", Kind: "SLO", State: "Firing", ActiveSince: &metav1.Time{Time: now},
		Target: &api.ResourceIdentity{Kind: "Deployment", Name: "app-0", UID: "app-0"},
	}}
	err := recordEvents(report, now, false)
	if !errors.Is(err, eventing.ErrOutboxFull) || len(report.Status.MetricEventKeys) != 0 {
		t.Fatalf("a full queue must keep the new alert available for replay: %v", err)
	}
	report.Status.ObservedAt = &metav1.Time{Time: now}
	setEventsCondition(report, err, now)
	report.Status.Outbox.Pending = nil
	store := &memoryStore{record: report}
	restarted := New("prod", "cluster", time.Minute, store, &memoryInventory{}, func() time.Time { return now })
	if _, err := restarted.Reconcile(t.Context(), "prod", api.NamespaceReportName); err != nil {
		t.Fatal(err)
	}
	report = store.record
	pending := report.Status.Outbox.Pending
	if len(report.Status.Outbox.Active) != 128 || len(pending) != 1 || pending[0].Rule != "metric.request-budget" {
		t.Fatalf("unexpected migrated outbox: %d baseline fingerprints, pending %+v", len(report.Status.Outbox.Active), pending)
	}
}

func (*fixtureMetrics) ResolveMetricTarget(_ context.Context, namespace, kind, name string) (observation.Ref, error) {
	return observation.Ref{Kind: kind, Namespace: namespace, Name: name, UID: "app"}, nil
}
