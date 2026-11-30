package observation

import (
	"context"
	"errors"
	"time"
)

var ErrDeploymentNotFound = errors.New("deployment not found")

type Availability string

const (
	AvailabilityUnknown Availability = ""
	Available           Availability = "Available"
	Unavailable         Availability = "Unavailable"
)

type Deployment struct {
	ResourceVersion    string
	UID                string
	Generation         int64
	ObservedGeneration int64
	DesiredReplicas    int32
	AvailableReplicas  int32
	Availability       Availability
	AvailabilitySince  time.Time
	Deleting           bool
}

type DeploymentReader interface {
	ReadDeployment(ctx context.Context, namespace, name string) (Deployment, error)
}
