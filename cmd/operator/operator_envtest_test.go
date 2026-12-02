package main

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	appsv1 "k8s.io/api/apps/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
)

func TestEnvironmentIncidentLifecycleAndLeaderHandoff(t *testing.T) {
	assets := os.Getenv("KUBEBUILDER_ASSETS")
	if assets == "" {
		t.Skip("set KUBEBUILDER_ASSETS to run Kubernetes integration")
	}

	env := &envtest.Environment{
		UseExistingCluster:       ptr.To(false),
		BinaryAssetsDirectory:    assets,
		CRDDirectoryPaths:        []string{"../../charts/kubeoperator/crds"},
		ErrorIfCRDPathMissing:    true,
		ControlPlaneStartTimeout: 30 * time.Second,
		ControlPlaneStopTimeout:  15 * time.Second,
	}
	config, err := env.Start()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	t.Cleanup(cancel)
	scheme := runtime.NewScheme()
	for _, add := range []func(*runtime.Scheme) error{api.AddToScheme, api.AddEventToScheme, api.AddRunbookToScheme, appsv1.AddToScheme, corev1.AddToScheme, coordinationv1.AddToScheme} {
		if err := add(scheme); err != nil {
			t.Fatal(err)
		}
	}
	kube, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}

	for _, ns := range []string{"workloads", "outside"} {
		if err := kube.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := kube.Create(ctx, &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Name: leaseName, Namespace: "workloads"}}); err != nil {
		t.Fatal(err)
	}

	installTestRunbook(t, ctx, kube)
	settings := options{
		namespace: "workloads", clusterID: "envtest", workers: 2, leaderElection: true,
		healthAddr: "0", metricsAddr: "0", retention: time.Hour, recheck: 5 * time.Second, unavailableFor: time.Second, pullEvents: true, eventAckWindow: time.Second,
	}
	managerConfig := managerOptions(settings)
	managerConfig.Controller.SkipNameValidation = ptr.To(true)
	firstManager, err := newManager(config, settings, managerConfig)
	first, stopFirst := startTestManager(t, ctx, firstManager, err)
	secondManager, err := newManager(config, settings, managerConfig)
	second, stopSecond := startTestManager(t, ctx, secondManager, err)
	var standby ctrl.Manager
	var stopLeader func()
	select {
	case <-first.Elected():
		standby, stopLeader = second, stopFirst
	case <-second.Elected():
		standby, stopLeader = first, stopSecond
	case <-ctx.Done():
		t.Fatal("no elected observer:", ctx.Err())
	}

	original := createTestDeployment(t, ctx, kube, "workloads")
	blocked := createUnscheduledChild(t, ctx, kube, original)
	outside := createTestDeployment(t, ctx, kube, "outside")
	setAvailability(t, ctx, kube, outside, corev1.ConditionFalse, time.Now().Add(-time.Minute), 0)
	setAvailability(t, ctx, kube, original, corev1.ConditionFalse, time.Now(), 0)
	reportTemplate := &api.ReliabilityReport{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: api.NamespaceReportName},
		Spec: api.ReportSpec{ClusterID: "envtest", IntervalSeconds: 30, MetricRules: []api.MetricRule{
			{Name: "checkout-budget", Version: "v1", TargetName: original.Name,
				SLO: &api.SLORule{ObjectiveBPS: 9900, ShortSeconds: 60, LongSeconds: 30, MinRequests: 1,
					ShortBurnMilli: 1000, LongBurnMilli: 1000}},
		}},
	}
	if err := kube.Create(ctx, reportTemplate.DeepCopyObject().(*api.ReliabilityReport)); !apierrors.IsInvalid(err) {
		t.Fatalf("expected non-increasing metric windows to be rejected: %v", err)
	}
	reportTemplate.Spec.MetricRules[0].SLO.LongSeconds = 120
	if err := kube.Create(ctx, reportTemplate); err != nil {
		t.Fatal(err)
	}
	firstReport := expectReport(t, ctx, kube, reportTemplate.Generation)
	assessments := firstReport.Status.MetricAssessments
	if len(assessments) != 1 || assessments[0].State != "Unknown" || assessments[0].Reason != "SourceDisabled" ||
		assessments[0].Target == nil || assessments[0].Target.UID != original.UID {
		t.Fatalf("unconfigured metric source should retain scoped Unknown evidence: %+v", assessments)
	}
	if !hasFinding(firstReport.Status.Faults, "pod.unschedulable", blocked.UID) ||
		!hasFinding(firstReport.Status.Risks, "deployment.single_replica", original.UID) {
		t.Fatalf("missing initial namespace findings: %#v", firstReport.Status)
	}

	current := expectIncident(t, ctx, kube, original.UID, api.IncidentOpen, metav1.ConditionFalse, 1)
	if current.Spec.Initial.DetectedAt.Sub(current.Spec.Initial.UnavailableSince.Time) < settings.unavailableFor {
		t.Fatal("opened before the sustained failure window")
	}
	if current.Spec.Target.Namespace != "workloads" || current.Spec.Target.Tenant != "workloads" || current.Spec.Target.ClusterID != "envtest" {
		t.Fatalf("unexpected identity: %#v", current.Spec.Target)
	}

	firstInvestigation := expectInvestigation(t, ctx, kube, current, 1)
	if firstInvestigation.Topology.Quality != api.EvidenceComplete || len(firstInvestigation.Topology.Edges) != 2 ||
		len(firstInvestigation.Analysis.Candidates) != 1 || firstInvestigation.Analysis.Candidates[0].Code != "SchedulingBlocked" ||
		len(firstInvestigation.Analysis.Candidates[0].SupportingPods) != 1 || firstInvestigation.Analysis.Candidates[0].SupportingPods[0] != blocked.UID {
		t.Fatalf("unexpected investigation: %#v", firstInvestigation)
	}

	mutation := client.RawPatch(types.MergePatchType, []byte(`{"spec":{"target":{"uid":"different"}}}`))
	if err := kube.Patch(ctx, current.DeepCopy(), mutation); !apierrors.IsInvalid(err) {
		t.Fatalf("changing Incident spec should fail validation, received %v", err)
	}

	risk := expectEvent(t, ctx, kube, api.RiskDetected, "deployment.single_replica", original.UID)
	expectEvent(t, ctx, kube, api.FaultDetected, "pod.unschedulable", blocked.UID)
	expectEvent(t, ctx, kube, api.FaultDetected, "deployment.availability", original.UID)
	waitForTestRun(t, ctx, kube, risk)
	verifyOutboxProtection(t, ctx, kube, firstReport, current)
	verifyJournalRepair(t, ctx, kube, risk)
	pull := expectPullDelivery(t, ctx, kube, risk, func(status api.EventDeliveryStatus) bool { return status.Attempts >= 2 })

	stopLeader()
	commitPullReceipt(t, ctx, kube, pull)
	select {
	case <-standby.Elected():
	case <-ctx.Done():
		t.Fatal("standby did not acquire the Lease:", ctx.Err())
	}

	acknowledged := expectPullDelivery(t, ctx, kube, risk, func(status api.EventDeliveryStatus) bool {
		return status.Phase == api.DeliveryAcknowledged && status.Reason == "ReceiptCommitted"
	})
	if acknowledged.UID != pull.UID {
		t.Fatal("delivery changed identity after handoff")
	}
	verifyEventReplay(t, ctx, kube, risk)

	var changedReport api.ReliabilityReport
	if err := kube.Get(ctx, client.ObjectKeyFromObject(firstReport), &changedReport); err != nil {
		t.Fatal(err)
	}
	changedReport.Spec.IntervalSeconds = 31
	if err := kube.Update(ctx, &changedReport); err != nil {
		t.Fatal(err)
	}
	secondReport := expectReport(t, ctx, kube, changedReport.Generation)
	if secondReport.UID != firstReport.UID || !secondReport.Status.ObservedAt.After(firstReport.Status.ObservedAt.Time) {
		t.Fatalf("report did not continue after Lease handoff: %#v", secondReport.Status)
	}
	reportStore := kubernetes.ReportStore{Reader: kube, Writer: kube}
	if err := reportStore.UpdateStatus(ctx, firstReport); !apierrors.IsConflict(err) {
		t.Fatalf("stale report status should fail CAS, received %v", err)
	}

	var scaled appsv1.Deployment
	if err := kube.Get(ctx, client.ObjectKeyFromObject(original), &scaled); err != nil {
		t.Fatal(err)
	}
	scaled.Spec.Replicas = ptr.To(int32(2))
	if err := kube.Update(ctx, &scaled); err != nil {
		t.Fatal(err)
	}
	unknown := expectIncident(t, ctx, kube, original.UID, api.IncidentOpen, metav1.ConditionUnknown, 1)
	if condition := meta.FindStatusCondition(unknown.Status.Conditions, "Available"); condition.Reason != "GenerationPending" {
		t.Fatalf("unexpected condition: %#v", condition)
	}

	setAvailability(t, ctx, kube, original, corev1.ConditionTrue, time.Now(), 2)
	recovered := expectIncident(t, ctx, kube, original.UID, api.IncidentResolved, metav1.ConditionTrue, 1)
	if recovered.UID != current.UID {
		t.Fatal("leader handoff changed Incident identity")
	}
	expectEvent(t, ctx, kube, api.FaultRecovered, "deployment.availability", original.UID)
	verifyEvidenceBackup(t, ctx, kube, recovered)
	store := kubernetes.IncidentStore{Reader: kube, Writer: kube}
	if err := store.UpdateStatus(ctx, current); !apierrors.IsConflict(err) {
		t.Fatalf("stale status should fail compare-and-swap, received %v", err)
	}
	if err := store.Delete(ctx, current); !apierrors.IsConflict(err) {
		t.Fatalf("stale cleanup should fail compare-and-swap, received %v", err)
	}

	setAvailability(t, ctx, kube, original, corev1.ConditionFalse, time.Now().Add(-time.Minute), 0)
	reopened := expectIncident(t, ctx, kube, original.UID, api.IncidentOpen, metav1.ConditionFalse, 2)
	secondInvestigation := expectInvestigation(t, ctx, kube, reopened, 2)
	if secondInvestigation.Topology.DeploymentGeneration != scaled.Generation || secondInvestigation.Attempts != 1 {
		t.Fatalf("new occurrence retained stale investigation: %#v", secondInvestigation)
	}
	if err := kube.Delete(ctx, original); err != nil {
		t.Fatal(err)
	}
	expectIncident(t, ctx, kube, original.UID, api.IncidentClosed, metav1.ConditionUnknown, 2)

	replacement := createTestDeployment(t, ctx, kube, "workloads")
	setAvailability(t, ctx, kube, replacement, corev1.ConditionFalse, time.Now().Add(-time.Minute), 0)
	next := expectIncident(t, ctx, kube, replacement.UID, api.IncidentOpen, metav1.ConditionFalse, 1)
	if next.Name == current.Name || next.UID == current.UID {
		t.Fatal("replacement deployment inherited the previous Incident")
	}

	newInvestigation := expectInvestigation(t, ctx, kube, next, 1)
	if len(newInvestigation.Topology.Edges) != 0 || len(newInvestigation.Analysis.Candidates) != 0 {
		t.Fatalf("replacement inherited old ownership edges: %#v", newInvestigation)
	}

	var records api.IncidentList
	if err := kube.List(ctx, &records); err != nil {
		t.Fatal(err)
	}
	if len(records.Items) != 2 {
		t.Fatalf("expected exactly two Incidents across all namespaces, got %#v", records.Items)
	}
}

func startTestManager(t *testing.T, parent context.Context, manager ctrl.Manager, err error) (ctrl.Manager, func()) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(parent)
	done := make(chan error, 1)
	go func() { done <- manager.Start(ctx) }()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			cancel()
			select {
			case err := <-done:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(20 * time.Second):
				t.Error("manager did not stop")
			}
		})
	}
	t.Cleanup(stop)
	return manager, stop
}

func createTestDeployment(t *testing.T, ctx context.Context, kube client.Client, namespace string) *appsv1.Deployment {
	t.Helper()
	labels := map[string]string{"app": "availability-check"}
	deployment := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "api", Namespace: namespace},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Selector: &metav1.LabelSelector{MatchLabels: labels},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "api", Image: "registry.k8s.io/pause:3.10"}}},
			},
		},
	}
	if err := kube.Create(ctx, deployment); err != nil {
		t.Fatal(err)
	}
	return deployment
}

func setAvailability(t *testing.T, ctx context.Context, kube client.Client, deployment *appsv1.Deployment, available corev1.ConditionStatus, since time.Time, count int32) {
	t.Helper()
	var current appsv1.Deployment
	if err := kube.Get(ctx, client.ObjectKeyFromObject(deployment), &current); err != nil {
		t.Fatal(err)
	}
	current.Status.ObservedGeneration = current.Generation
	current.Status.Replicas = *current.Spec.Replicas
	current.Status.ReadyReplicas = count
	current.Status.AvailableReplicas = count
	current.Status.Conditions = []appsv1.DeploymentCondition{{
		Type: appsv1.DeploymentAvailable, Status: available, LastTransitionTime: metav1.NewTime(since),
	}}
	if err := kube.Status().Update(ctx, &current); err != nil {
		t.Fatal(err)
	}
}

func expectIncident(t *testing.T, ctx context.Context, kube client.Client, targetUID types.UID, phase api.IncidentPhase, available metav1.ConditionStatus, occurrences int64) *api.Incident {
	t.Helper()
	var result *api.Incident
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		var records api.IncidentList
		if err := kube.List(ctx, &records, client.InNamespace("workloads")); err != nil {
			return false, err
		}
		for _, record := range records.Items {
			condition := meta.FindStatusCondition(record.Status.Conditions, "Available")
			if record.Spec.Target.UID == targetUID && record.Status.Phase == phase && record.Status.Occurrences == occurrences &&
				condition != nil && condition.Status == available && condition.ObservedGeneration == record.Generation {
				result = record.DeepCopy()
				return true, nil
			}
		}
		return false, nil
	})
	if err != nil {
		t.Fatalf("wait for %s/%s (%d) for %s: %v", phase, available, occurrences, targetUID, err)
	}
	return result
}

func createUnscheduledChild(t *testing.T, ctx context.Context, kube client.Client, deployment *appsv1.Deployment) *corev1.Pod {
	t.Helper()
	set := &appsv1.ReplicaSet{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: deployment.Namespace, Name: "blocked-set",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "Deployment", Name: deployment.Name, UID: deployment.UID, Controller: ptr.To(true),
			}},
		},
		Spec: appsv1.ReplicaSetSpec{
			Selector: deployment.Spec.Selector.DeepCopy(),
			Template: *deployment.Spec.Template.DeepCopy(),
		},
	}
	if err := kube.Create(ctx, set); err != nil {
		t.Fatal(err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: deployment.Namespace, Name: "blocked-pod",
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "apps/v1", Kind: "ReplicaSet", Name: set.Name, UID: set.UID, Controller: ptr.To(true),
			}},
		},
		Spec: *deployment.Spec.Template.Spec.DeepCopy(),
	}
	if err := kube.Create(ctx, pod); err != nil {
		t.Fatal(err)
	}
	pod.Status.Conditions = []corev1.PodCondition{{
		Type: corev1.PodScheduled, Status: corev1.ConditionFalse, Reason: corev1.PodReasonUnschedulable,
		LastTransitionTime: metav1.NewTime(time.Now().Add(-time.Minute)),
	}}
	if err := kube.Status().Update(ctx, pod); err != nil {
		t.Fatal(err)
	}
	return pod
}

func expectInvestigation(t *testing.T, ctx context.Context, kube client.Client, record *api.Incident, occurrence int64) *api.InvestigationStatus {
	t.Helper()
	var result *api.InvestigationStatus
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		var current api.Incident
		if err := kube.Get(ctx, client.ObjectKeyFromObject(record), &current); err != nil {
			return false, err
		}
		result = current.Status.Investigation
		return result != nil && result.Occurrence == occurrence && result.Topology.Quality != api.EvidenceUnknown, nil
	})
	if err != nil {
		t.Fatalf("wait for investigation %s/%d: %v (last state: %#v)", record.Name, occurrence, err, result)
	}
	return result
}

func verifyEvidenceBackup(t *testing.T, ctx context.Context, kube client.Client, record *api.Incident) {
	t.Helper()
	if record.Status.Investigation == nil {
		t.Fatal("resolving the incident lost its investigation")
	}
	backup := record.Status.Investigation.DeepCopy()
	key := client.ObjectKeyFromObject(record)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest api.Incident
		if err := kube.Get(ctx, key, &latest); err != nil {
			return err
		}
		latest.Status.Investigation = nil
		return kube.Status().Update(ctx, &latest)
	}); err != nil {
		t.Fatal(err)
	}

	var current api.Incident
	if err := kube.Get(ctx, key, &current); err != nil {
		t.Fatal(err)
	}
	if current.Status.Investigation != nil || current.Status.Phase != api.IncidentResolved {
		t.Fatalf("expected legacy status replacement to remove evidence: %#v", current.Status)
	}
	current.Status.Investigation = backup
	if err := kube.Status().Update(ctx, &current); err != nil {
		t.Fatalf("restore the backed up evidence: %v", err)
	}
	restored := expectInvestigation(t, ctx, kube, &current, backup.Occurrence)
	if len(restored.Topology.Edges) != len(backup.Topology.Edges) || !restored.ObservedAt.Equal(&backup.ObservedAt) {
		t.Fatalf("restored the wrong snapshot: %#v", restored)
	}
}

func expectReport(t *testing.T, ctx context.Context, kube client.Client, generation int64) *api.ReliabilityReport {
	t.Helper()
	var record api.ReliabilityReport
	err := wait.PollUntilContextTimeout(ctx, 100*time.Millisecond, 12*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := kube.Get(ctx, client.ObjectKey{Namespace: "workloads", Name: api.NamespaceReportName}, &record); err != nil {
			return false, err
		}
		ready := meta.FindStatusCondition(record.Status.Conditions, "Ready")
		return ready != nil && ready.Status == metav1.ConditionTrue && ready.ObservedGeneration == generation &&
			record.Status.ObservedAt != nil && record.Status.NextScanAt != nil && len(record.Status.Coverage) == 4, nil
	})
	if err != nil {
		t.Fatalf("wait for namespace report generation %d: %v (%#v)", generation, err, record.Status)
	}
	return &record
}

func hasFinding(findings []api.ScanFinding, code string, uid types.UID) bool {
	for _, finding := range findings {
		if finding.Code == code && finding.Target.UID == uid {
			return true
		}
	}
	return false
}
