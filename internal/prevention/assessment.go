package prevention

import (
	"github.com/rainyZhou2/KubeOperator/internal/observation"
	"github.com/rainyZhou2/KubeOperator/internal/topology"
)

func Assess(inventory observation.Inventory) []observation.Signal {
	var risks []observation.Signal
	var placements map[observation.Ref]placement
	if inventory.Complete("Pod") && inventory.Complete("ReplicaSet") {
		placements = workloadPlacements(inventory)
	}
	for _, workload := range inventory.Deployments {
		if workload.Deleting {
			continue
		}
		if workload.DesiredReplicas == 1 {
			risks = append(risks, observation.Signal{Code: "deployment.single_replica", Target: workload.Ref})
		}
		current := workload.Generation > 0 && workload.ObservedGeneration == workload.Generation
		sample := placements[workload.Ref]
		if current && workload.DesiredReplicas >= 2 && workload.AvailableReplicas >= 2 &&
			sample.replicas >= workload.AvailableReplicas && !sample.distributed && !sample.unknown {
			risks = append(risks, observation.Signal{Code: "deployment.single_node", Target: workload.Ref})
		}
	}
	for _, claim := range inventory.Claims {
		if claim.ResizePending {
			risks = append(risks, observation.Signal{Code: "pvc.filesystem_resize_pending", Target: claim.Ref})
		}
	}
	return risks
}

type placement struct {
	replicas    int32
	node        string
	distributed bool
	unknown     bool
}

func workloadPlacements(inventory observation.Inventory) map[observation.Ref]placement {
	graph := topology.Build(inventory)
	owners := make(map[observation.Ref]observation.Ref)
	for _, edge := range graph.Edges {
		if edge.Type == "owns" {
			owners[edge.To] = edge.From
		}
	}
	result := make(map[observation.Ref]placement)
	for _, pod := range inventory.Pods {
		if !pod.Ready || pod.Inactive {
			continue
		}
		root := owners[owners[pod.Ref]]
		if root.Kind != "Deployment" {
			continue
		}
		current := result[root]
		current.replicas++
		if pod.NodeName == "" {
			current.unknown = true
		} else if current.node == "" {
			current.node = pod.NodeName
		} else if current.node != pod.NodeName {
			current.distributed = true
		}
		result[root] = current
	}
	return result
}
