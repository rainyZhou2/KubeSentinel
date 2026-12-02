package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const NamespacePolicyName = "namespace-policy"

type PolicyMode string

const (
	PolicyObserveOnly PolicyMode = "ObserveOnly"
	PolicyRuleDriven  PolicyMode = "RuleDriven"
)

type ReliabilityPolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ReliabilityPolicySpec `json:"spec"`
}

type ReliabilityPolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ReliabilityPolicy `json:"items"`
}

type ReliabilityPolicySpec struct {
	Mode       PolicyMode `json:"mode"`
	EventTypes []string   `json:"eventTypes,omitempty"`
	Rules      []string   `json:"rules,omitempty"`
	RunbookRef string     `json:"runbookRef,omitempty"`
}

type RunbookStep string

const (
	InspectTarget  RunbookStep = "InspectTarget"
	VerifyResource RunbookStep = "VerifyResource"
	ExecuteAction  RunbookStep = "ExecuteAction"
)

type Runbook struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              RunbookSpec `json:"spec"`
}

type RunbookList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Runbook `json:"items"`
}

type RunbookSpec struct {
	Version         string             `json:"version"`
	DeadlineSeconds int32              `json:"deadlineSeconds"`
	Steps           []RunbookStep      `json:"steps"`
	Remediation     *RunbookActionPlan `json:"remediation,omitempty"`
}

type RunbookActionPlan struct {
	TargetName   string          `json:"targetName"`
	Replicas     int32           `json:"replicas,omitempty"`
	Rollback     *RollbackIntent `json:"rollback,omitempty"`
	Compensation *RollbackIntent `json:"compensation,omitempty"`
}

type RunbookRun struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              RunbookRunSpec   `json:"spec"`
	Status            RunbookRunStatus `json:"status,omitempty,omitzero"`
}

type RunbookRunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RunbookRun `json:"items"`
}

type RunbookRunSpec struct {
	EventID          string                 `json:"eventID"`
	EventSource      string                 `json:"eventSource"`
	EventType        string                 `json:"eventType"`
	EventFingerprint string                 `json:"eventFingerprint"`
	Rule             string                 `json:"rule"`
	RuleVersion      string                 `json:"ruleVersion"`
	EventObservedAt  metav1.Time            `json:"eventObservedAt"`
	Target           TargetRef              `json:"target"`
	Policy           RunbookObjectVersion   `json:"policy"`
	Template         RunbookTemplateVersion `json:"template"`
	DeadlineSeconds  int32                  `json:"deadlineSeconds"`
	Steps            []RunbookStep          `json:"steps"`
	Remediation      *RunbookActionPlan     `json:"remediation,omitempty"`
}

type RunbookObjectVersion struct {
	Name       string    `json:"name"`
	UID        types.UID `json:"uid"`
	Generation int64     `json:"generation"`
}

type RunbookTemplateVersion struct {
	RunbookObjectVersion `json:",inline"`
	Version              string `json:"version"`
	Hash                 string `json:"hash"`
}

type RunbookPhase string

const (
	RunbookPending             RunbookPhase = "Pending"
	RunbookRunning             RunbookPhase = "Running"
	RunbookWaitingObservation  RunbookPhase = "WaitingObservation"
	RunbookWaitingApproval     RunbookPhase = "WaitingApproval"
	RunbookWaitingVerification RunbookPhase = "WaitingVerification"
	RunbookCompensated         RunbookPhase = "Compensated"
	RunbookSucceeded           RunbookPhase = "Succeeded"
	RunbookFailed              RunbookPhase = "Failed"
	RunbookManualReview        RunbookPhase = "ManualReview"
)

type TargetState string

const (
	TargetReady    TargetState = "Ready"
	TargetNotReady TargetState = "NotReady"
	TargetUnknown  TargetState = "Unknown"
	TargetChanged  TargetState = "TargetChanged"
)

type RunbookObservation struct {
	State              TargetState `json:"state"`
	Reason             string      `json:"reason"`
	ResourceVersion    string      `json:"resourceVersion,omitempty"`
	Generation         int64       `json:"generation,omitempty"`
	ObservedGeneration int64       `json:"observedGeneration,omitempty"`
}

type RunbookStepResult struct {
	Step        RunbookStep        `json:"step"`
	Attempt     int32              `json:"attempt"`
	ObservedAt  metav1.Time        `json:"observedAt"`
	Observation RunbookObservation `json:"observation"`
}

type RunbookRunStatus struct {
	Phase                RunbookPhase         `json:"phase,omitempty"`
	Reason               string               `json:"reason,omitempty"`
	NextStep             int32                `json:"nextStep,omitempty"`
	StartedAt            *metav1.Time         `json:"startedAt,omitempty"`
	FinishedAt           *metav1.Time         `json:"finishedAt,omitempty"`
	NextAttemptAt        *metav1.Time         `json:"nextAttemptAt,omitempty"`
	Results              []RunbookStepResult  `json:"results,omitempty"`
	LastAttempt          *RunbookStepResult   `json:"lastAttempt,omitempty"`
	BusinessVerification TargetState          `json:"businessVerification,omitempty"`
	Action               *RunbookActionStatus `json:"action,omitempty"`
	Compensation         *RunbookActionStatus `json:"compensation,omitempty"`
	Conditions           []metav1.Condition   `json:"conditions,omitempty"`
}

type RunbookActionStatus struct {
	Name                    string    `json:"name"`
	UID                     types.UID `json:"uid,omitempty"`
	ExpectedResourceVersion string    `json:"expectedResourceVersion"`
	Phase                   string    `json:"phase,omitempty"`
	Reason                  string    `json:"reason,omitempty"`
	ResourceVerification    string    `json:"resourceVerification,omitempty"`
	BusinessVerification    string    `json:"businessVerification,omitempty"`
}

func AddRunbookToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion, &ReliabilityPolicy{}, &ReliabilityPolicyList{}, &Runbook{}, &RunbookList{}, &RunbookRun{}, &RunbookRunList{})
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

func (in *ReliabilityPolicy) DeepCopy() *ReliabilityPolicy {
	if in == nil {
		return nil
	}
	out := new(ReliabilityPolicy)
	*out = *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.EventTypes = slices.Clone(in.Spec.EventTypes)
	out.Spec.Rules = slices.Clone(in.Spec.Rules)
	return out
}

func (in *ReliabilityPolicy) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *ReliabilityPolicyList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := new(ReliabilityPolicyList)
	*out = *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ReliabilityPolicy, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return out
}

func (in *Runbook) DeepCopy() *Runbook {
	if in == nil {
		return nil
	}
	out := new(Runbook)
	*out = *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.Steps = slices.Clone(in.Spec.Steps)
	out.Spec.Remediation = in.Spec.Remediation.DeepCopy()
	return out
}

func (in *Runbook) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *RunbookList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := new(RunbookList)
	*out = *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]Runbook, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return out
}

func (in *RunbookRun) DeepCopy() *RunbookRun {
	if in == nil {
		return nil
	}
	out := new(RunbookRun)
	*out = *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.Steps = slices.Clone(in.Spec.Steps)
	out.Spec.Remediation = in.Spec.Remediation.DeepCopy()
	out.Status.StartedAt = in.Status.StartedAt.DeepCopy()
	out.Status.FinishedAt = in.Status.FinishedAt.DeepCopy()
	out.Status.NextAttemptAt = in.Status.NextAttemptAt.DeepCopy()
	out.Status.Results = slices.Clone(in.Status.Results)
	out.Status.Conditions = slices.Clone(in.Status.Conditions)
	if in.Status.Action != nil {
		action := *in.Status.Action
		out.Status.Action = &action
	}
	if in.Status.Compensation != nil {
		compensation := *in.Status.Compensation
		out.Status.Compensation = &compensation
	}
	if in.Status.LastAttempt != nil {
		last := *in.Status.LastAttempt
		out.Status.LastAttempt = &last
	}
	return out
}

func (in *RunbookActionPlan) DeepCopy() *RunbookActionPlan {
	if in == nil {
		return nil
	}
	out := *in
	if in.Rollback != nil {
		rollback := *in.Rollback
		out.Rollback = &rollback
	}
	if in.Compensation != nil {
		compensation := *in.Compensation
		out.Compensation = &compensation
	}
	return &out
}

func (in *RunbookRun) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *RunbookRunList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := new(RunbookRunList)
	*out = *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]RunbookRun, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return out
}
