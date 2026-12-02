package main

import (
	"bytes"
	"encoding/json"
	"io"
	"testing"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestDigestsRunbookActionForIndependentApproval(t *testing.T) {
	run := &api.RunbookRun{
		ObjectMeta: metav1.ObjectMeta{Namespace: "workloads", Name: "run-test", UID: "run", CreationTimestamp: metav1.Now()},
		Spec: api.RunbookRunSpec{Target: api.TargetRef{ClusterID: "local", Name: "app", UID: "app-uid"},
			DeadlineSeconds: int32(time.Minute / time.Second), Remediation: &api.RunbookActionPlan{TargetName: "app", Replicas: 3}},
	}
	request := action.RunbookRequest(run, api.RunbookPrimaryAction, "123")
	request.TypeMeta = metav1.TypeMeta{Kind: "ActionRequest", APIVersion: api.GroupVersion.String()}
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	var output bytes.Buffer
	if err := runActions([]string{"digest"}, bytes.NewReader(raw), &output, io.Discard); err != nil {
		t.Fatal(err)
	}
	expected, err := action.Digest(request)
	if err != nil {
		t.Fatal(err)
	}
	if output.String() != expected+"\n" {
		t.Fatalf("approval digest = %q, want %q", output.String(), expected)
	}
}
