package v1alpha1

import (
	"slices"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

const (
	ScalePolicyName   = "deployment-scale"
	OperationScale    = ""
	OperationRollback = "DeploymentRollback"
)

type ActionRequest struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ActionRequestSpec   `json:"spec"`
	Status            ActionRequestStatus `json:"status,omitempty,omitzero"`
}

type ActionRequestList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ActionRequest `json:"items"`
}

type ActionRequestSpec struct {
	ClusterID               string            `json:"clusterID"`
	TargetName              string            `json:"targetName"`
	TargetUID               types.UID         `json:"targetUID"`
	ExpectedResourceVersion string            `json:"expectedResourceVersion"`
	Replicas                int32             `json:"replicas"`
	IdempotencyKey          string            `json:"idempotencyKey"`
	DryRun                  bool              `json:"dryRun"`
	ExpiresAt               metav1.Time       `json:"expiresAt"`
	Operation               string            `json:"operation,omitempty"`
	Rollback                *RollbackIntent   `json:"rollback,omitempty"`
	Runbook                 *RunbookActionRef `json:"runbook,omitempty"`
}

type RunbookActionSlot string

const (
	RunbookPrimaryAction RunbookActionSlot = "Primary"
	RunbookCompensation  RunbookActionSlot = "Compensation"
)

type RunbookActionRef struct {
	Name                   string            `json:"name"`
	UID                    types.UID         `json:"uid"`
	Slot                   RunbookActionSlot `json:"slot"`
	ExpectedTemplateDigest string            `json:"expectedTemplateDigest,omitempty"`
}

type RollbackIntent struct {
	ReplicaSetName string    `json:"replicaSetName"`
	ReplicaSetUID  types.UID `json:"replicaSetUID"`
	Revision       int64     `json:"revision"`
	TemplateDigest string    `json:"templateDigest"`
}

type ActionRequestStatus struct {
	Phase                   string                  `json:"phase,omitempty"`
	Reason                  string                  `json:"reason,omitempty"`
	Epoch                   int64                   `json:"epoch,omitempty"`
	ClaimUID                types.UID               `json:"claimUID,omitempty"`
	ApplyStartedAt          *metav1.Time            `json:"applyStartedAt,omitempty"`
	FinishedAt              *metav1.Time            `json:"finishedAt,omitempty"`
	ObservedReplicas        *int32                  `json:"observedReplicas,omitempty"`
	ObservedResourceVersion string                  `json:"observedResourceVersion,omitempty"`
	ResourceVerification    string                  `json:"resourceVerification,omitempty"`
	ResourceVerifiedAt      *metav1.Time            `json:"resourceVerifiedAt,omitempty"`
	BusinessVerification    string                  `json:"businessVerification,omitempty"`
	Resolution              *ActionResolutionRecord `json:"resolution,omitempty"`
	BusinessPolicy          *BusinessSLIPolicy      `json:"businessPolicy,omitempty"`
	BusinessEvidence        *BusinessSLIEvidence    `json:"businessEvidence,omitempty"`
}

type ActionApproval struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ActionApprovalSpec `json:"spec"`
}

type ActionApprovalList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ActionApproval `json:"items"`
}

type ActionApprovalSpec struct {
	RequestUID       types.UID   `json:"requestUID"`
	RequestDigest    string      `json:"requestDigest"`
	PolicyUID        types.UID   `json:"policyUID"`
	PolicyGeneration int64       `json:"policyGeneration"`
	ExpiresAt        metav1.Time `json:"expiresAt"`
}

type ScalePolicy struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ScalePolicySpec `json:"spec"`
}

type ScalePolicyList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ScalePolicy `json:"items"`
}

type ScalePolicySpec struct {
	ClusterID       string                 `json:"clusterID"`
	AllowedTargets  []string               `json:"allowedTargets,omitempty"`
	MaxReplicas     int32                  `json:"maxReplicas"`
	MaxIncrease     int32                  `json:"maxIncrease"`
	CooldownSeconds int32                  `json:"cooldownSeconds"`
	Enabled         bool                   `json:"enabled"`
	RollbackTargets []RollbackTargetPolicy `json:"rollbackTargets,omitempty"`
	BusinessSLI     *BusinessSLIPolicy     `json:"businessSLI,omitempty"`
}

type ScaleClaim struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ScaleClaimSpec   `json:"spec"`
	Status            ScaleClaimStatus `json:"status,omitempty,omitzero"`
}

type ScaleClaimList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ScaleClaim `json:"items"`
}

type ScaleClaimSpec struct {
	ClusterID  string    `json:"clusterID"`
	TargetName string    `json:"targetName"`
	TargetUID  types.UID `json:"targetUID"`
}

type ScaleClaimStatus struct {
	HolderName    string       `json:"holderName,omitempty"`
	HolderUID     types.UID    `json:"holderUID,omitempty"`
	Epoch         int64        `json:"epoch,omitempty"`
	LastAppliedAt *metav1.Time `json:"lastAppliedAt,omitempty"`
}

func AddActionToScheme(scheme *runtime.Scheme) error {
	scheme.AddKnownTypes(GroupVersion,
		&ActionRequest{}, &ActionRequestList{},
		&ActionApproval{}, &ActionApprovalList{},
		&ActionResolution{}, &ActionResolutionList{},
		&ScalePolicy{}, &ScalePolicyList{},
		&ScaleClaim{}, &ScaleClaimList{},
	)
	metav1.AddToGroupVersion(scheme, GroupVersion)
	return nil
}

func (in *ActionRequest) DeepCopy() *ActionRequest {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	if in.Spec.Rollback != nil {
		rollback := *in.Spec.Rollback
		out.Spec.Rollback = &rollback
	}
	if in.Spec.Runbook != nil {
		runbook := *in.Spec.Runbook
		out.Spec.Runbook = &runbook
	}
	out.Status.ApplyStartedAt = in.Status.ApplyStartedAt.DeepCopy()
	out.Status.FinishedAt = in.Status.FinishedAt.DeepCopy()
	out.Status.ResourceVerifiedAt = in.Status.ResourceVerifiedAt.DeepCopy()
	if in.Status.ObservedReplicas != nil {
		replicas := *in.Status.ObservedReplicas
		out.Status.ObservedReplicas = &replicas
	}
	if in.Status.Resolution != nil {
		resolution := *in.Status.Resolution
		out.Status.Resolution = &resolution
	}
	if in.Status.BusinessPolicy != nil {
		policy := *in.Status.BusinessPolicy
		out.Status.BusinessPolicy = &policy
	}
	out.Status.BusinessEvidence = in.Status.BusinessEvidence.deepCopy()
	return &out
}

func (in *ActionRequest) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *ActionRequestList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ActionRequest, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return &out
}

func (in *ActionApproval) DeepCopy() *ActionApproval {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	return &out
}

func (in *ActionApproval) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *ActionApprovalList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ActionApproval, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return &out
}

func (in *ScalePolicy) DeepCopy() *ScalePolicy {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Spec.AllowedTargets = slices.Clone(in.Spec.AllowedTargets)
	out.Spec.RollbackTargets = slices.Clone(in.Spec.RollbackTargets)
	if in.Spec.BusinessSLI != nil {
		policy := *in.Spec.BusinessSLI
		out.Spec.BusinessSLI = &policy
	}
	return &out
}

func (in *ScalePolicy) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *ScalePolicyList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ScalePolicy, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return &out
}

func (in *ScaleClaim) DeepCopy() *ScaleClaim {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	out.Status.LastAppliedAt = in.Status.LastAppliedAt.DeepCopy()
	return &out
}

func (in *ScaleClaim) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *ScaleClaimList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ScaleClaim, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return &out
}
