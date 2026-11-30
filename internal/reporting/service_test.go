package reporting

import (
	"context"
	"errors"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
