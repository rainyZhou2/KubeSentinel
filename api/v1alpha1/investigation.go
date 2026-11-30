package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

type EvidenceQuality string

const (
	EvidenceComplete EvidenceQuality = "Complete"
	EvidencePartial  EvidenceQuality = "Partial"
	EvidenceUnknown  EvidenceQuality = "Unknown"
)

type InvestigationStatus struct {
	Occurrence      int64            `json:"occurrence"`
	Attempts        int32            `json:"attempts"`
	StartedAt       metav1.Time      `json:"startedAt"`
	SampleStartedAt metav1.Time      `json:"sampleStartedAt"`
	ObservedAt      metav1.Time      `json:"observedAt"`
	NextAttemptAt   *metav1.Time     `json:"nextAttemptAt,omitempty"`
	Topology        TopologySnapshot `json:"topology"`
	Analysis        Analysis         `json:"analysis"`
}

type TopologySnapshot struct {
	Quality                    EvidenceQuality `json:"quality"`
	Reason                     string          `json:"reason"`
	DeploymentGeneration       int64           `json:"deploymentGeneration,omitempty"`
	DeploymentResourceVersion  string          `json:"deploymentResourceVersion,omitempty"`
	ReplicaSetsResourceVersion string          `json:"replicaSetsResourceVersion,omitempty"`
	PodsResourceVersion        string          `json:"podsResourceVersion,omitempty"`
	Edges                      []OwnershipEdge `json:"edges,omitempty"`
	Pods                       []PodEvidence   `json:"pods,omitempty"`
}

type ResourceIdentity struct {
	Kind string    `json:"kind"`
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

type OwnershipEdge struct {
	Owner                    ResourceIdentity `json:"owner"`
	Dependent                ResourceIdentity `json:"dependent"`
	Source                   string           `json:"source"`
	DependentResourceVersion string           `json:"dependentResourceVersion"`
}

type PodEvidence struct {
	UID               types.UID `json:"uid"`
	Inactive          bool      `json:"inactive,omitempty"`
	Scheduled         bool      `json:"scheduled,omitempty"`
	Ready             bool      `json:"ready,omitempty"`
	SchedulingBlocked bool      `json:"schedulingBlocked,omitempty"`
	ImagePullBlocked  bool      `json:"imagePullBlocked,omitempty"`
}

type Analysis struct {
	RuleVersion string      `json:"ruleVersion"`
	Conclusion  string      `json:"conclusion"`
	Candidates  []Candidate `json:"candidates,omitempty"`
}

type Candidate struct {
	Code                string      `json:"code"`
	ObservedSupport     int32       `json:"observedSupport"`
	SupportingPods      []types.UID `json:"supportingPods"`
	CounterEvidencePods []types.UID `json:"counterEvidencePods,omitempty"`
}

func (in *InvestigationStatus) DeepCopy() *InvestigationStatus {
	if in == nil {
		return nil
	}
	out := *in
	out.NextAttemptAt = in.NextAttemptAt.DeepCopy()
	out.Topology.Edges = slices.Clone(in.Topology.Edges)
	out.Topology.Pods = slices.Clone(in.Topology.Pods)
	out.Analysis.Candidates = slices.Clone(in.Analysis.Candidates)
	for i := range out.Analysis.Candidates {
		candidate := &out.Analysis.Candidates[i]
		candidate.SupportingPods = slices.Clone(candidate.SupportingPods)
		candidate.CounterEvidencePods = slices.Clone(candidate.CounterEvidencePods)
	}
	return &out
}
