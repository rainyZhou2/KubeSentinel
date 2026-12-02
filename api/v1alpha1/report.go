package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

const NamespaceReportName = "namespace-overview"

type ReliabilityReport struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ReportSpec   `json:"spec"`
	Status            ReportStatus `json:"status,omitempty,omitzero"`
}

type ReliabilityReportList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ReliabilityReport `json:"items"`
}

type ReportSpec struct {
	ClusterID       string       `json:"clusterID"`
	IntervalSeconds int32        `json:"intervalSeconds"`
	MetricRules     []MetricRule `json:"metricRules,omitempty"`
}

type MetricRule struct {
	Name       string        `json:"name"`
	Version    string        `json:"version"`
	TargetName string        `json:"targetName"`
	SLO        *SLORule      `json:"slo,omitempty"`
	Capacity   *CapacityRule `json:"capacity,omitempty"`
}

type SLORule struct {
	ObjectiveBPS   int32 `json:"objectiveBPS"`
	ShortSeconds   int32 `json:"shortSeconds"`
	LongSeconds    int32 `json:"longSeconds"`
	ShortBurnMilli int32 `json:"shortBurnMilli"`
	LongBurnMilli  int32 `json:"longBurnMilli"`
	MinRequests    int64 `json:"minRequests"`
}

type CapacityRule struct {
	LookbackMinutes int32 `json:"lookbackMinutes"`
	HorizonMinutes  int32 `json:"horizonMinutes"`
}

type MetricAssessment struct {
	Name              string            `json:"name"`
	Version           string            `json:"version"`
	Kind              string            `json:"kind"`
	State             string            `json:"state"`
	Reason            string            `json:"reason"`
	Target            *ResourceIdentity `json:"target,omitempty"`
	ActiveSince       *metav1.Time      `json:"activeSince,omitempty"`
	DataThrough       *metav1.Time      `json:"dataThrough,omitempty"`
	ShortBurnMilli    int64             `json:"shortBurnMilli,omitempty"`
	LongBurnMilli     int64             `json:"longBurnMilli,omitempty"`
	ExhaustionSeconds *int64            `json:"exhaustionSeconds,omitempty"`
}

type ReportStatus struct {
	MetricAssessments []MetricAssessment `json:"metricAssessments,omitempty"`
	MetricEventKeys   []string           `json:"metricEventKeys,omitempty"`
	Outbox            Outbox             `json:"outbox,omitempty,omitzero"`
	RuleVersion       string             `json:"ruleVersion,omitempty"`
	ObservedAt        *metav1.Time       `json:"observedAt,omitempty"`
	NextScanAt        *metav1.Time       `json:"nextScanAt,omitempty"`
	Coverage          []ReportCoverage   `json:"coverage,omitempty"`
	Faults            []ScanFinding      `json:"faults,omitempty"`
	Risks             []ScanFinding      `json:"risks,omitempty"`
	Truncated         bool               `json:"truncated,omitempty"`
	Conditions        []metav1.Condition `json:"conditions,omitempty"`
}

type ReportCoverage struct {
	Kind            string `json:"kind"`
	Quality         string `json:"quality"`
	ResourceVersion string `json:"resourceVersion,omitempty"`
}

type ScanFinding struct {
	Code          string           `json:"code"`
	Target        ResourceIdentity `json:"target"`
	ObservedSince *metav1.Time     `json:"observedSince,omitempty"`
}

func (in *ReliabilityReport) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.MetricRules = slices.Clone(in.Spec.MetricRules)
	for i := range out.Spec.MetricRules {
		rule := &out.Spec.MetricRules[i]
		if rule.SLO != nil {
			config := *rule.SLO
			rule.SLO = &config
		}
		if rule.Capacity != nil {
			config := *rule.Capacity
			rule.Capacity = &config
		}
	}
	out.Status.MetricAssessments = slices.Clone(in.Status.MetricAssessments)
	out.Status.MetricEventKeys = slices.Clone(in.Status.MetricEventKeys)
	for i := range out.Status.MetricAssessments {
		assessment := &out.Status.MetricAssessments[i]
		if assessment.Target != nil {
			target := *assessment.Target
			assessment.Target = &target
		}
		assessment.ActiveSince = assessment.ActiveSince.DeepCopy()
		assessment.DataThrough = assessment.DataThrough.DeepCopy()
		if assessment.ExhaustionSeconds != nil {
			seconds := *assessment.ExhaustionSeconds
			assessment.ExhaustionSeconds = &seconds
		}
	}
	out.Status.Outbox = in.Status.Outbox.DeepCopy()
	out.Status.ObservedAt = in.Status.ObservedAt.DeepCopy()
	out.Status.NextScanAt = in.Status.NextScanAt.DeepCopy()
	out.Status.Coverage = slices.Clone(in.Status.Coverage)
	out.Status.Conditions = slices.Clone(in.Status.Conditions)
	out.Status.Faults = copyFindings(in.Status.Faults)
	out.Status.Risks = copyFindings(in.Status.Risks)
	return &out
}

func (in *ReliabilityReportList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ReliabilityReport, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopyObject().(*ReliabilityReport)
		}
	}
	return &out
}

func copyFindings(findings []ScanFinding) []ScanFinding {
	out := slices.Clone(findings)
	for i := range out {
		out[i].ObservedSince = out[i].ObservedSince.DeepCopy()
	}
	return out
}
