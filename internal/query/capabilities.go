package query

import wire "github.com/rainyZhou2/KubeOperator/api/query/v1"

func (s *Service) Capabilities() wire.Capabilities {
	ops := []wire.Capability{
		{Name: "capabilities.get", Method: "GET", Path: "/v1/capabilities"},
		{Name: "openapi.get", Method: "GET", Path: "/v1/openapi.json"},
		{Name: "resource.list", Method: "GET", Path: "/v1/resources", Permissions: []string{"list deployments.apps"}},
		{Name: "resource.inspect", Method: "GET", Path: "/v1/resources/{name}", Permissions: []string{"get deployments.apps"}, Inspect: true},
		{Name: "topology.query", Method: "POST", Path: "/v1/topology/query", Permissions: []string{
			"list deployments.apps", "list replicasets.apps", "list statefulsets.apps", "list daemonsets.apps",
			"list pods", "list persistentvolumeclaims", "list services", "list jobs.batch", "list cronjobs.batch", "list endpointslices.discovery.k8s.io"}},
		{Name: "incident.list", Method: "GET", Path: "/v1/incidents", Permissions: []string{"list incidents.reliability.kubeoperator.io"}},
		{Name: "incident.inspect", Method: "GET", Path: "/v1/incidents/{id}", Permissions: []string{"get incidents.reliability.kubeoperator.io"}, Inspect: true},
		{Name: "fault.analyze", Method: "POST", Path: "/v1/rca/analyze", Permissions: []string{"get incidents.reliability.kubeoperator.io"}},
		{Name: "event.list", Method: "GET", Path: "/v1/events", Permissions: []string{"list reliabilityevents.reliability.kubeoperator.io"}},
		{Name: "action.inspect", Method: "GET", Path: "/v1/actions/{id}", Permissions: []string{"get actionrequests.reliability.kubeoperator.io"}, Inspect: true},
		{Name: "report.inspect", Method: "GET", Path: "/v1/report", Permissions: []string{"get reliabilityreports.reliability.kubeoperator.io/namespace-overview"}, Inspect: true},
	}
	for i := range ops {
		ops[i].Version = wire.Version
		ops[i].Risk = "ReadOnly"
		if ops[i].Permissions == nil {
			ops[i].Permissions = []string{}
		}
	}
	return wire.Capabilities{APIVersion: wire.Version, Mode: "ObserveOnly", ClusterID: s.clusterID, OpenAPI: "/v1/openapi.json", Operations: ops}
}
