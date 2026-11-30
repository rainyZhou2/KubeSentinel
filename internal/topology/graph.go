package topology

import (
	"cmp"
	"slices"
	"time"

	"github.com/rainyZhou2/KubeOperator/internal/observation"
)

const maxRelationships = 8192

type Graph struct {
	ClusterID  string                 `json:"clusterID"`
	Namespace  string                 `json:"namespace"`
	StartedAt  time.Time              `json:"startedAt"`
	ObservedAt time.Time              `json:"observedAt"`
	Coverage   []observation.Coverage `json:"coverage"`
	Nodes      []observation.Ref      `json:"nodes"`
	Edges      []Edge                 `json:"edges"`
	Unresolved []Reference            `json:"unresolved,omitempty"`
	Truncated  bool                   `json:"truncated,omitempty"`
}

type Edge struct {
	Type   string          `json:"type"`
	From   observation.Ref `json:"from"`
	To     observation.Ref `json:"to"`
	Source string          `json:"source"`
	Ready  *bool           `json:"ready,omitempty"`
}

type Reference struct {
	From       observation.Ref `json:"from"`
	TargetKind string          `json:"targetKind"`
	TargetName string          `json:"targetName"`
	Source     string          `json:"source"`
}

type nameKey struct {
	kind, namespace, name string
}

type graphBuilder struct {
	Graph
	index map[nameKey]observation.Ref
	edges map[[3]string]int
}

func Build(input observation.Inventory) Graph {
	builder := graphBuilder{
		Graph: Graph{
			ClusterID: input.ClusterID, Namespace: input.Namespace, StartedAt: input.StartedAt, ObservedAt: input.ObservedAt,
			Coverage: input.Coverage, Nodes: []observation.Ref{}, Edges: []Edge{},
		},
		index: make(map[nameKey]observation.Ref),
		edges: make(map[[3]string]int),
	}
	for _, workload := range input.Deployments {
		builder.add(workload.Ref)
	}
	for _, set := range input.ReplicaSets {
		builder.add(set.Ref)
	}
	for _, workload := range input.OtherWorkloads {
		builder.add(workload.Ref)
	}
	for _, pod := range input.Pods {
		builder.add(pod.Ref)
	}
	for _, service := range input.Services {
		builder.add(service)
	}
	for _, slice := range input.EndpointSlices {
		builder.add(slice.Ref)
	}
	for _, claim := range input.Claims {
		builder.add(claim.Ref)
	}
	for _, node := range input.Nodes {
		builder.add(node.Ref)
	}
	for _, volume := range input.Volumes {
		builder.add(volume.Ref)
	}

	for _, set := range input.ReplicaSets {
		builder.connect("owns", "ownerReferences.controller", set.Owner, set.Ref, nil)
	}
	for _, workload := range input.OtherWorkloads {
		builder.connect("owns", "ownerReferences.controller", workload.Owner, workload.Ref, nil)
	}
	for _, pod := range input.Pods {
		builder.connect("owns", "ownerReferences.controller", pod.Owner, pod.Ref, nil)
		if pod.NodeName != "" {
			builder.resolve("runs_on", "pod.spec.nodeName", pod.Ref, nameKey{"Node", "", pod.NodeName})
		}
		for _, claim := range pod.Claims {
			builder.resolve("mounts", "pod.spec.volumes.persistentVolumeClaim", pod.Ref, nameKey{"PersistentVolumeClaim", pod.Namespace, claim})
		}
	}
	for _, slice := range input.EndpointSlices {
		if slice.Owner.UID != "" {
			builder.connect("owns", "ownerReferences.controller", slice.Owner, slice.Ref, nil)
		}
		if slice.ServiceName != "" {
			if service, ok := builder.index[nameKey{"Service", slice.Namespace, slice.ServiceName}]; ok {
				builder.connect("selects_endpoints", "endpointslice.label.service-name", service, slice.Ref, nil)
			}
		}
		for _, endpoint := range slice.Endpoints {
			builder.connect("routes_to", "endpointslice.endpoints.targetRef", slice.Ref, endpoint.Target, endpoint.Ready)
		}
	}
	volumes := make(map[string]observation.Volume, len(input.Volumes))
	for _, volume := range input.Volumes {
		volumes[volume.Name] = volume
	}
	for _, claim := range input.Claims {
		if claim.VolumeName == "" {
			continue
		}
		if volume, ok := volumes[claim.VolumeName]; ok && volume.Claim == claim.Ref {
			builder.connect("bound_to", "pvc.spec.volumeName+pv.spec.claimRef", claim.Ref, volume.Ref, nil)
		} else {
			builder.reference(Reference{From: claim.Ref, TargetKind: "PersistentVolume", TargetName: claim.VolumeName, Source: "pvc.spec.volumeName"})
		}
	}

	slices.SortFunc(builder.Nodes, compareRef)
	slices.SortFunc(builder.Edges, func(a, b Edge) int {
		return cmp.Or(compareRef(a.From, b.From), cmp.Compare(a.Type, b.Type), compareRef(a.To, b.To))
	})
	return builder.Graph
}

func compareRef(a, b observation.Ref) int {
	return cmp.Or(cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Namespace, b.Namespace), cmp.Compare(a.Name, b.Name), cmp.Compare(a.UID, b.UID))
}

func (g *graphBuilder) add(ref observation.Ref) {
	clusterScoped := ref.Kind == "Node" || ref.Kind == "PersistentVolume"
	if ref.UID == "" || ref.Name == "" || (clusterScoped && ref.Namespace != "") || (!clusterScoped && ref.Namespace != g.Namespace) {
		return
	}
	key := nameKey{ref.Kind, ref.Namespace, ref.Name}
	if _, exists := g.index[key]; !exists {
		g.index[key] = ref
		g.Nodes = append(g.Nodes, ref)
	}
}

func (g *graphBuilder) connect(kind, source string, from, to observation.Ref, ready *bool) {
	if from.UID == "" || to.UID == "" || g.index[nameKey{from.Kind, from.Namespace, from.Name}] != from || g.index[nameKey{to.Kind, to.Namespace, to.Name}] != to {
		return
	}
	key := [3]string{kind, from.UID, to.UID}
	if index, exists := g.edges[key]; exists {
		old := &g.Edges[index]
		if old.Ready == nil || ready == nil || *old.Ready != *ready {
			old.Ready = nil
		}
		return
	}
	if len(g.Edges) == maxRelationships {
		g.Truncated = true
		return
	}
	g.edges[key] = len(g.Edges)
	g.Edges = append(g.Edges, Edge{Type: kind, Source: source, From: from, To: to, Ready: ready})
}

func (g *graphBuilder) resolve(kind, source string, from observation.Ref, target nameKey) {
	if to, ok := g.index[target]; ok {
		g.connect(kind, source, from, to, nil)
	} else {
		g.reference(Reference{From: from, TargetKind: target.kind, TargetName: target.name, Source: source})
	}
}

func (g *graphBuilder) reference(ref Reference) {
	if ref.From.UID == "" || g.index[nameKey{ref.From.Kind, ref.From.Namespace, ref.From.Name}] != ref.From {
		return
	}
	if len(g.Unresolved) == maxRelationships {
		g.Truncated = true
		return
	}
	g.Unresolved = append(g.Unresolved, ref)
}
