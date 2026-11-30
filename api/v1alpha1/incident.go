package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

var GroupVersion = schema.GroupVersion{Group: "reliability.kubeoperator.io", Version: "v1alpha1"}

var schemeBuilder = runtime.NewSchemeBuilder(register)

var AddToScheme = schemeBuilder.AddToScheme

func register(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &Incident{}, &IncidentList{}, &ReliabilityReport{}, &ReliabilityReportList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

type Incident struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              IncidentSpec   `json:"spec"`
	Status            IncidentStatus `json:"status,omitempty,omitzero"`
}

type IncidentList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Incident `json:"items"`
}

type TargetRef struct {
	Tenant     string    `json:"tenant"`
	ClusterID  string    `json:"clusterID"`
	APIVersion string    `json:"apiVersion"`
	Kind       string    `json:"kind"`
	Namespace  string    `json:"namespace"`
	Name       string    `json:"name"`
	UID        types.UID `json:"uid"`
}

type IncidentSpec struct {
	Target      TargetRef   `json:"target"`
	Rule        string      `json:"rule"`
	RuleVersion string      `json:"ruleVersion"`
	Initial     Observation `json:"initial"`
}

type Observation struct {
	DetectedAt                metav1.Time `json:"detectedAt"`
	UnavailableSince          metav1.Time `json:"unavailableSince"`
	Generation                int64       `json:"generation"`
	DesiredReplicas           int32       `json:"desiredReplicas"`
	AvailableReplicas         int32       `json:"availableReplicas"`
	ResourceVersion           string      `json:"resourceVersion"`
	MinimumUnavailableSeconds int32       `json:"minimumUnavailableSeconds"`
}

const AvailabilityCondition = "Available"

type IncidentPhase string

const (
	IncidentOpen     IncidentPhase = "Open"
	IncidentResolved IncidentPhase = "Resolved"
	IncidentClosed   IncidentPhase = "Closed"
)

type IncidentStatus struct {
	Outbox        Outbox               `json:"outbox,omitempty,omitzero"`
	Phase         IncidentPhase        `json:"phase,omitempty"`
	Occurrences   int64                `json:"occurrences,omitempty"`
	FinishedAt    *metav1.Time         `json:"finishedAt,omitempty"`
	Conditions    []metav1.Condition   `json:"conditions,omitempty"`
	Investigation *InvestigationStatus `json:"investigation,omitempty"`
}
