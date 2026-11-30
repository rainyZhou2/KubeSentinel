package kubernetes

import (
	"context"
	"testing"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/detection"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDerivedCoverageCannotExceedParentSource(t *testing.T) {
	for _, quality := range []string{observation.Unknown, observation.Partial, observation.Complete} {
		var inventory observation.Inventory
		if err := collectReferences(context.Background(), nil, &inventory, "Node", quality, nil, func(*corev1.Node) {}); err != nil {
			t.Fatal(err)
		}
		if got := inventory.Quality("Node"); got != quality {
			t.Fatalf("parent %s produced derived coverage %s", quality, got)
		}
	}
}

func TestCrashDetectionUsesConsecutiveExitEvidenceBetweenBackoffSamples(t *testing.T) {
	now := time.Date(2026, 11, 30, 1, 0, 0, 0, time.UTC)
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "crash", Namespace: "prod", UID: "pod"}}
	pod.Status.Phase = corev1.PodRunning
	pod.Status.ContainerStatuses = []corev1.ContainerStatus{{
		RestartCount:         3,
		State:                corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 42, FinishedAt: metav1.NewTime(now.Add(-time.Second))}},
		LastTerminationState: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 42, FinishedAt: metav1.NewTime(now.Add(-20 * time.Second))}},
	}}
	normalized, _ := normalizePod(pod, false)
	findings := detection.Baseline(observation.Inventory{Pods: []observation.Pod{normalized}}, now, 30*time.Second)
	if len(findings) != 1 || findings[0].Code != "pod.crash_loop" {
		t.Fatalf("repeated exits should be detected: %#v", findings)
	}
	normalized.Ready = true
	if got := detection.Baseline(observation.Inventory{Pods: []observation.Pod{normalized}}, now, 30*time.Second); len(got) != 0 {
		t.Fatalf("recovered workload emitted faults: %#v", got)
	}
}
