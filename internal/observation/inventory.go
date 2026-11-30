package observation

import (
	"context"
	"time"
)

type Ref struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

type Workload struct {
	Ref
	Deployment
}

type OwnedResource struct {
	Ref
	Owner Ref
}

type ReplicaSet = OwnedResource

type Pod struct {
	Ref
	Owner              Ref
	NodeName           string
	Claims             []string
	Ready              bool
	Inactive           bool
	Failed             bool
	Deleting           bool
	CrashLoop          bool
	PreviousFailureAt  time.Time
	LastFailureAt      time.Time
	LastOOMAt          time.Time
	UnschedulableSince time.Time
}

type EndpointSlice struct {
	Ref
	Owner       Ref
	ServiceName string
	Endpoints   []Endpoint
}

type Endpoint struct {
	Target Ref
	Ready  *bool
}

type Claim struct {
	Ref
	VolumeName    string
	ResizePending bool
}

type Node struct {
	Ref
	NotReadySince    time.Time
	UnreachableSince time.Time
}

type Volume struct {
	Ref
	Claim Ref
}

type Coverage struct {
	Kind            string `json:"kind"`
	Quality         string `json:"quality"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

const (
	Complete = "Complete"
	Partial  = "Partial"
	Unknown  = "Unknown"
	Disabled = "Disabled"
)

type Inventory struct {
	ClusterID      string
	Namespace      string
	StartedAt      time.Time
	ObservedAt     time.Time
	Coverage       []Coverage
	Deployments    []Workload
	ReplicaSets    []ReplicaSet
	OtherWorkloads []OwnedResource
	Pods           []Pod
	Services       []Ref
	EndpointSlices []EndpointSlice
	Claims         []Claim
	Nodes          []Node
	Volumes        []Volume
}

func (i Inventory) Complete(kind string) bool {
	return i.Quality(kind) == Complete
}

func (i Inventory) Quality(kind string) string {
	for _, coverage := range i.Coverage {
		if coverage.Kind == kind {
			return coverage.Quality
		}
	}
	return Unknown
}

type Signal struct {
	Code   string    `json:"code"`
	Target Ref       `json:"target"`
	Since  time.Time `json:"since,omitempty,omitzero"`
}

type InventoryOptions struct {
	Topology          bool
	ClusterReferences bool
}

type InventoryReader interface {
	ReadInventory(context.Context, string, string, InventoryOptions) (Inventory, error)
}
