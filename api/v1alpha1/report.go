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
	ClusterID       string `json:"clusterID"`
	IntervalSeconds int32  `json:"intervalSeconds"`
}

type ReportStatus struct {
	Outbox      Outbox             `json:"outbox,omitempty,omitzero"`
	RuleVersion string             `json:"ruleVersion,omitempty"`
	ObservedAt  *metav1.Time       `json:"observedAt,omitempty"`
	NextScanAt  *metav1.Time       `json:"nextScanAt,omitempty"`
	Coverage    []ReportCoverage   `json:"coverage,omitempty"`
	Faults      []ScanFinding      `json:"faults,omitempty"`
	Risks       []ScanFinding      `json:"risks,omitempty"`
	Truncated   bool               `json:"truncated,omitempty"`
	Conditions  []metav1.Condition `json:"conditions,omitempty"`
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
