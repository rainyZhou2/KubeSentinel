package query

import (
	"context"

	wire "github.com/rainyZhou2/KubeOperator/api/query/v1"
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"github.com/rainyZhou2/KubeOperator/internal/topology"
)

func (s *Service) Topology(ctx context.Context) (wire.Topology, error) {
	inventory, err := s.inventory.ReadInventory(ctx, s.clusterID, s.namespace, observation.InventoryOptions{Topology: true})
	if err != nil {
		return wire.Topology{}, err
	}
	graph := topology.Build(inventory)
	result := wire.Topology{
		ClusterID: s.clusterID, Namespace: s.namespace, StartedAt: graph.StartedAt, ObservedAt: graph.ObservedAt,
		Truncated: graph.Truncated, Coverage: make([]wire.Coverage, 0, len(graph.Coverage)),
		Nodes: make([]wire.Ref, 0, len(graph.Nodes)), Edges: make([]wire.Edge, 0, len(graph.Edges)),
		Unresolved: make([]wire.Reference, 0, len(graph.Unresolved)),
	}
	for _, coverage := range graph.Coverage {
		result.Coverage = append(result.Coverage, wire.Coverage{Kind: coverage.Kind, Quality: string(coverage.Quality), ResourceVersion: coverage.ResourceVersion})
	}
	for _, node := range graph.Nodes {
		if node.Namespace == s.namespace {
			result.Nodes = append(result.Nodes, s.topologyRef(node))
		}
	}
	for _, edge := range graph.Edges {
		if edge.From.Namespace == s.namespace && edge.To.Namespace == s.namespace {
			result.Edges = append(result.Edges, wire.Edge{
				Type: edge.Type, From: s.topologyRef(edge.From), To: s.topologyRef(edge.To), Source: edge.Source, Ready: edge.Ready})
		}
	}
	for _, ref := range graph.Unresolved {
		if ref.From.Namespace == s.namespace && ref.TargetKind != "Node" && ref.TargetKind != "PersistentVolume" {
			result.Unresolved = append(result.Unresolved, wire.Reference{
				From: s.topologyRef(ref.From), TargetKind: ref.TargetKind, TargetName: ref.TargetName, Source: ref.Source})
		}
	}
	return result, nil
}

func (s *Service) topologyRef(ref observation.Ref) wire.Ref {
	return s.ref(ref.Kind, ref.Namespace, ref.Name, ref.UID)
}
