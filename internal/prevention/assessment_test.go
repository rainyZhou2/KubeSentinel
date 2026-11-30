package prevention

import (
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"testing"
)

func TestCoLocationRequiresCompleteOwnershipAndPlacement(t *testing.T) {
	deploy := observation.Ref{Kind: "Deployment", Namespace: "prod", Name: "app", UID: "app"}
	rs := observation.Ref{Kind: "ReplicaSet", Namespace: "prod", Name: "rs", UID: "rs"}
	input := observation.Inventory{
		Namespace:   "prod",
		Coverage:    []observation.Coverage{{Kind: "Pod", Quality: observation.Complete}, {Kind: "ReplicaSet", Quality: observation.Complete}},
		Deployments: []observation.Workload{{Ref: deploy, Deployment: observation.Deployment{Generation: 2, ObservedGeneration: 2, DesiredReplicas: 2, AvailableReplicas: 2}}},
		ReplicaSets: []observation.ReplicaSet{{Ref: rs, Owner: deploy}},
		Pods: []observation.Pod{
			{Ref: observation.Ref{Kind: "Pod", Namespace: "prod", Name: "one", UID: "a"}, Owner: rs, Ready: true, NodeName: "node"},
			{Ref: observation.Ref{Kind: "Pod", Namespace: "prod", Name: "two", UID: "b"}, Owner: rs, Ready: true, NodeName: "node"},
		},
	}
	if got := Assess(input); len(got) != 1 || got[0].Code != "deployment.single_node" {
		t.Fatalf("expected co-location risk: %#v", got)
	}
	input.Coverage[0].Quality = observation.Partial
	if got := Assess(input); len(got) != 0 {
		t.Fatalf("partial sample generated a co-location risk: %#v", got)
	}
	input.Coverage[0].Quality = observation.Complete
	input.Pods[1].NodeName = "another-node"
	if got := Assess(input); len(got) != 0 {
		t.Fatalf("spread pods generated a co-location risk: %#v", got)
	}
}
