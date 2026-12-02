// Package v1 defines the public read-only Reliability Query API.
package v1

import (
	_ "embed"
	"time"
)

const (
	Version             = "v1"
	DefaultLimit        = 25
	MaxLimit            = 100
	MaxCursorBytes      = 4096
	MaxBearerTokenBytes = 8192
)

// OpenAPI is the embedded document served by GET /v1/openapi.json. Treat it as read-only.
//
//go:embed openapi.json
var OpenAPI []byte

// Page carries an opaque cursor and the source collection's resource version.
type Page[T any] struct {
	Items           []T    `json:"items"`
	NextCursor      string `json:"nextCursor,omitempty"`
	ResourceVersion string `json:"resourceVersion"`
}

type Ref struct {
	Tenant    string `json:"tenant"`
	ClusterID string `json:"clusterId"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	UID       string `json:"uid"`
}

type Coverage struct {
	Kind            string `json:"kind"`
	Quality         string `json:"quality"`
	ResourceVersion string `json:"resourceVersion"`
}

type Deployment struct {
	Target             Ref    `json:"target"`
	DesiredReplicas    int32  `json:"desiredReplicas"`
	AvailableReplicas  int32  `json:"availableReplicas"`
	Generation         int64  `json:"generation"`
	ObservedGeneration int64  `json:"observedGeneration"`
	ResourceVersion    string `json:"resourceVersion"`
}

type Incident struct {
	ID          string     `json:"id"`
	Target      Ref        `json:"target"`
	Phase       string     `json:"phase"`
	Occurrences int64      `json:"occurrences"`
	OpenedAt    time.Time  `json:"openedAt"`
	FinishedAt  *time.Time `json:"finishedAt,omitempty"`
	Rule        string     `json:"rule"`
}

type Analysis struct {
	IncidentID  string      `json:"incidentId"`
	Occurrence  int64       `json:"occurrence"`
	Quality     string      `json:"quality"`
	RuleVersion string      `json:"ruleVersion"`
	Conclusion  string      `json:"conclusion"`
	ObservedAt  *time.Time  `json:"observedAt,omitempty"`
	Candidates  []Candidate `json:"candidates"`
}

type Candidate struct {
	Code                string   `json:"code"`
	ObservedSupport     int32    `json:"observedSupport"`
	SupportingPods      []string `json:"supportingPods"`
	CounterEvidencePods []string `json:"counterEvidencePods"`
}

type Event struct {
	ID          string    `json:"id"`
	Type        string    `json:"type"`
	Rule        string    `json:"rule"`
	RuleVersion string    `json:"ruleVersion"`
	Fingerprint string    `json:"fingerprint"`
	Target      Ref       `json:"target"`
	OccurredAt  time.Time `json:"occurredAt"`
}

type Action struct {
	ID                   string     `json:"id"`
	Operation            string     `json:"operation"`
	Phase                string     `json:"phase"`
	Reason               string     `json:"reason"`
	ResourceVerification string     `json:"resourceVerification"`
	BusinessVerification string     `json:"businessVerification"`
	Target               Ref        `json:"target"`
	FinishedAt           *time.Time `json:"finishedAt,omitempty"`
	Resolved             bool       `json:"resolved"`
}

type MetricAssessment struct {
	Name              string     `json:"name"`
	Version           string     `json:"version"`
	Kind              string     `json:"kind"`
	State             string     `json:"state"`
	Reason            string     `json:"reason"`
	Target            *Ref       `json:"target,omitempty"`
	ActiveSince       *time.Time `json:"activeSince,omitempty"`
	DataThrough       *time.Time `json:"dataThrough,omitempty"`
	ShortBurnMilli    int64      `json:"shortBurnMilli,omitempty"`
	LongBurnMilli     int64      `json:"longBurnMilli,omitempty"`
	ExhaustionSeconds *int64     `json:"exhaustionSeconds,omitempty"`
}

type Report struct {
	MetricAssessments []MetricAssessment `json:"metricAssessments,omitempty"`
	Namespace         string             `json:"namespace"`
	ClusterID         string             `json:"clusterId"`
	RuleVersion       string             `json:"ruleVersion"`
	ObservedAt        *time.Time         `json:"observedAt,omitempty"`
	Coverage          []Coverage         `json:"coverage"`
	Faults            []Finding          `json:"faults"`
	Risks             []Finding          `json:"risks"`
	Truncated         bool               `json:"truncated"`
}

type Finding struct {
	Code          string     `json:"code"`
	Target        Ref        `json:"target"`
	ObservedSince *time.Time `json:"observedSince,omitempty"`
}

type Topology struct {
	ClusterID  string      `json:"clusterId"`
	Namespace  string      `json:"namespace"`
	StartedAt  time.Time   `json:"startedAt"`
	ObservedAt time.Time   `json:"observedAt"`
	Coverage   []Coverage  `json:"coverage"`
	Nodes      []Ref       `json:"nodes"`
	Edges      []Edge      `json:"edges"`
	Unresolved []Reference `json:"unresolved"`
	Truncated  bool        `json:"truncated"`
}

type Edge struct {
	Type   string `json:"type"`
	From   Ref    `json:"from"`
	To     Ref    `json:"to"`
	Source string `json:"source"`
	Ready  *bool  `json:"ready,omitempty"`
}

type Reference struct {
	From       Ref    `json:"from"`
	TargetKind string `json:"targetKind"`
	TargetName string `json:"targetName"`
	Source     string `json:"source"`
}

type TopologyRequest struct {
	Namespace string `json:"namespace"`
}

type AnalysisRequest struct {
	Namespace  string `json:"namespace"`
	IncidentID string `json:"incidentId"`
}

type Capabilities struct {
	APIVersion string       `json:"apiVersion"`
	Mode       string       `json:"mode"`
	ClusterID  string       `json:"clusterId"`
	OpenAPI    string       `json:"openapi"`
	Operations []Capability `json:"operations"`
}

type Capability struct {
	Name        string   `json:"name"`
	Version     string   `json:"version"`
	Method      string   `json:"method"`
	Path        string   `json:"path"`
	Risk        string   `json:"risk"`
	Permissions []string `json:"permissions"`
	DryRun      bool     `json:"dryRun"`
	Inspect     bool     `json:"inspect"`
}

type Error struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	RequestID string `json:"requestId"`
	Retryable bool   `json:"retryable"`
}
