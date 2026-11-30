package topology

import (
	"context"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
)

const (
	MaxReplicaSets = 16
	MaxPods        = 48
)

type Collector interface {
	Collect(context.Context, api.TargetRef) (api.TopologySnapshot, error)
}
