package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
)

type ActionResolution struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`
	Spec              ActionResolutionSpec `json:"spec"`
}

type ActionResolutionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []ActionResolution `json:"items"`
}

type ActionResolutionSpec struct {
	RequestUID              types.UID   `json:"requestUID"`
	RequestDigest           string      `json:"requestDigest"`
	PolicyUID               types.UID   `json:"policyUID"`
	PolicyGeneration        int64       `json:"policyGeneration"`
	ClaimUID                types.UID   `json:"claimUID"`
	Epoch                   int64       `json:"epoch"`
	ObservedResourceVersion string      `json:"observedResourceVersion"`
	AuditReference          string      `json:"auditReference"`
	ExpiresAt               metav1.Time `json:"expiresAt"`
}

type ActionResolutionRecord struct {
	ResolutionUID           types.UID   `json:"resolutionUID"`
	ClaimUID                types.UID   `json:"claimUID"`
	Epoch                   int64       `json:"epoch"`
	ObservedResourceVersion string      `json:"observedResourceVersion"`
	AuditReference          string      `json:"auditReference"`
	ResolvedAt              metav1.Time `json:"resolvedAt"`
}

type RollbackTargetPolicy struct {
	TargetName     string `json:"targetName"`
	TemplateDigest string `json:"templateDigest"`
}

type BusinessSLIPolicy struct {
	WindowSeconds   int32 `json:"windowSeconds"`
	MinRequests     int64 `json:"minRequests"`
	MaxErrorRateBPS int32 `json:"maxErrorRateBPS"`
	MaxP95Millis    int32 `json:"maxP95Millis"`
}

type BusinessSLIEvidence struct {
	Baseline   *SLIWindow `json:"baseline,omitempty"`
	PostAction *SLIWindow `json:"postAction,omitempty"`
}

type SLIWindow struct {
	Start        metav1.MicroTime `json:"start"`
	End          metav1.MicroTime `json:"end"`
	Requests     int64            `json:"requests"`
	ErrorRateBPS int32            `json:"errorRateBPS"`
	P95Millis    int32            `json:"p95Millis"`
}

func (in *ActionResolution) DeepCopy() *ActionResolution {
	if in == nil {
		return nil
	}
	out := *in
	in.ObjectMeta.DeepCopyInto(&out.ObjectMeta)
	return &out
}

func (in *ActionResolution) DeepCopyObject() runtime.Object {
	if out := in.DeepCopy(); out != nil {
		return out
	}
	return nil
}

func (in *ActionResolutionList) DeepCopyObject() runtime.Object {
	if in == nil {
		return nil
	}
	out := *in
	in.ListMeta.DeepCopyInto(&out.ListMeta)
	if in.Items != nil {
		out.Items = make([]ActionResolution, len(in.Items))
		for i := range in.Items {
			out.Items[i] = *in.Items[i].DeepCopy()
		}
	}
	return &out
}

func (in *BusinessSLIEvidence) deepCopy() *BusinessSLIEvidence {
	if in == nil {
		return nil
	}
	out := *in
	if in.Baseline != nil {
		baseline := *in.Baseline
		out.Baseline = &baseline
	}
	if in.PostAction != nil {
		postAction := *in.PostAction
		out.PostAction = &postAction
	}
	return &out
}
