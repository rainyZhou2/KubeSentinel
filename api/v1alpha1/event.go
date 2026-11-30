package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const (
	LocalStream    = "local"
	PullStream     = "pull"
	FaultDetected  = "fault.detected"
	RiskDetected   = "risk.detected"
	FaultRecovered = "fault.recovered"
)

type EventOrigin struct {
	Kind string    `json:"kind"`
	Name string    `json:"name"`
	UID  types.UID `json:"uid"`
}

type EventEnvelope struct {
	SpecVersion string      `json:"specversion"`
	Subject     string      `json:"subject"`
	Time        metav1.Time `json:"time"`
	ID          string      `json:"id"`
	Source      string      `json:"source"`
	Type        string      `json:"type"`
	Fingerprint string      `json:"fingerprint"`
	Rule        string      `json:"rule"`
	RuleVersion string      `json:"ruleVersion"`
	Target      TargetRef   `json:"target"`
	Origin      EventOrigin `json:"origin"`
	ObservedAt  metav1.Time `json:"observedAt"`
}

type Outbox struct {
	Sequence int64           `json:"sequence,omitempty"`
	Active   []string        `json:"active,omitempty"`
	Pending  []EventEnvelope `json:"pending,omitempty"`
}

func (in Outbox) DeepCopy() Outbox {
	in.Active = slices.Clone(in.Active)
	in.Pending = slices.Clone(in.Pending)
	return in
}

type ReliabilityEvent struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              EventSpec `json:"spec"`
}

type EventSpec struct {
	Event   EventEnvelope `json:"event"`
	Streams []string      `json:"streams"`
}

type ReliabilityEventList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ReliabilityEvent `json:"items"`
}

type EventDelivery struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              EventDeliverySpec   `json:"spec"`
	Status            EventDeliveryStatus `json:"status,omitempty,omitzero"`
}

type EventDeliverySpec struct {
	EventID  string    `json:"eventID"`
	EventUID types.UID `json:"eventUID"`
	Stream   string    `json:"stream"`
}

type DeliveryPhase string

const (
	DeliveryAvailable    DeliveryPhase = "Available"
	DeliveryBackoff      DeliveryPhase = "Backoff"
	DeliveryAcknowledged DeliveryPhase = "Acknowledged"
	DeliveryDeadLetter   DeliveryPhase = "DeadLetter"
)

type EventDeliveryStatus struct {
	Phase         DeliveryPhase `json:"phase,omitempty"`
	Attempts      int32         `json:"attempts,omitempty"`
	NextAttemptAt *metav1.Time  `json:"nextAttemptAt,omitempty"`
	FinishedAt    *metav1.Time  `json:"finishedAt,omitempty"`
	Reason        string        `json:"reason,omitempty"`
}

type EventDeliveryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EventDelivery `json:"items"`
}

type EventReceipt struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              EventReceiptSpec `json:"spec"`
}

type EventReceiptSpec struct {
	EventID     string    `json:"eventID"`
	DeliveryUID types.UID `json:"deliveryUID"`
}

type EventReceiptList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []EventReceipt `json:"items"`
}

func AddEventToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &ReliabilityEvent{}, &ReliabilityEventList{}, &EventDelivery{}, &EventDeliveryList{}, &EventReceipt{}, &EventReceiptList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

func (in *ReliabilityEvent) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.Streams = slices.Clone(in.Spec.Streams)
	return &out
}

func (in *ReliabilityEventList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	out.Items = slices.Clone(in.Items)
	for i := range out.Items {
		out.Items[i] = *in.Items[i].DeepCopyObject().(*ReliabilityEvent)
	}
	return &out
}

func (in *EventDelivery) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Status.NextAttemptAt = in.Status.NextAttemptAt.DeepCopy()
	out.Status.FinishedAt = in.Status.FinishedAt.DeepCopy()
	return &out
}

func (in *EventDeliveryList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	out.Items = slices.Clone(in.Items)
	for i := range out.Items {
		out.Items[i] = *in.Items[i].DeepCopyObject().(*EventDelivery)
	}
	return &out
}

func (in *EventReceipt) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	return &out
}

func (in *EventReceiptList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	out.Items = slices.Clone(in.Items)
	for i := range out.Items {
		out.Items[i] = *in.Items[i].DeepCopyObject().(*EventReceipt)
	}
	return &out
}
