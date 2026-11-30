package topology

import (
	"testing"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

func TestGraphResolvesOwnersRoutesAndStorageWithinScope(t *testing.T) {
	ref := func(kind, name, uid string) observation.Ref {
		return observation.Ref{Kind: kind, Namespace: "prod", Name: name, UID: uid}
	}
	deployment := ref("Deployment", "api", "new")
	replicaSet := ref("ReplicaSet", "api-rs", "rs")
	pod := ref("Pod", "pod", "pod")
	service := ref("Service", "api", "service")
	claim := ref("PersistentVolumeClaim", "data", "claim")
	old := ref("Deployment", "api", "old")
	input := observation.Inventory{
		Namespace:   "prod",
		Deployments: []observation.Workload{{Ref: deployment}},
		ReplicaSets: []observation.ReplicaSet{{Ref: replicaSet, Owner: deployment}, {Ref: ref("ReplicaSet", "old", "old-rs"), Owner: old}},
		Pods:        []observation.Pod{{Ref: pod, Owner: replicaSet, NodeName: "node-a", Claims: []string{"data"}}},
		Services:    []observation.Ref{service},
		EndpointSlices: []observation.EndpointSlice{{
			Ref: ref("EndpointSlice", "api-1", "slice"), ServiceName: "api", Owner: service,
			Endpoints: []observation.Endpoint{
				{Target: pod}, {Target: ref("Pod", "pod", "old-pod")}, {Target: observation.Ref{Kind: "Pod", Namespace: "other", Name: pod.Name, UID: pod.UID}},
			},
		}},
		Claims:  []observation.Claim{{Ref: claim, VolumeName: "pv"}},
		Nodes:   []observation.Node{{Ref: observation.Ref{Kind: "Node", Name: "node-a", UID: "node"}}},
		Volumes: []observation.Volume{{Ref: observation.Ref{Kind: "PersistentVolume", Name: "pv", UID: "pv"}, Claim: claim}},
	}

	got := Build(input)
	if len(got.Edges) != 8 {
		t.Fatalf("want eight sourced links, got %#v", got.Edges)
	}
	seen := map[string]int{}
	for _, edge := range got.Edges {
		seen[edge.Type]++
		if edge.From.UID == "old" || edge.From.UID == "old-rs" || edge.To.UID == "old-pod" {
			t.Fatalf("stale ownership accepted: %#v", edge)
		}
	}
	if seen["owns"] != 3 || seen["selects_endpoints"] != 1 || seen["routes_to"] != 1 || seen["runs_on"] != 1 || seen["mounts"] != 1 || seen["bound_to"] != 1 {
		t.Fatal(seen)
	}
}

func TestSliceSelectionRemainsSeparateFromOwnership(t *testing.T) {
	owner := observation.Ref{Kind: "Service", Namespace: "prod", Name: "owner", UID: "owner"}
	selected := observation.Ref{Kind: "Service", Namespace: "prod", Name: "selected", UID: "selected"}
	slice := observation.Ref{Kind: "EndpointSlice", Namespace: "prod", Name: "slice", UID: "slice"}
	graph := Build(observation.Inventory{
		Namespace: "prod", Services: []observation.Ref{owner, selected},
		EndpointSlices: []observation.EndpointSlice{{Ref: slice, Owner: owner, ServiceName: selected.Name}},
	})
	if len(graph.Edges) != 2 || graph.Edges[0].Type != "owns" || graph.Edges[0].From != owner ||
		graph.Edges[1].Type != "selects_endpoints" || graph.Edges[1].From != selected {
		t.Fatalf("selection must follow the service label independently of ownership: %#v", graph.Edges)
	}
}
