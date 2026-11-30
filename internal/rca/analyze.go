package rca

import (
	"cmp"
	"slices"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
)

const maxReferences = 8

func Analyze(snapshot api.TopologySnapshot) api.Analysis {
	result := api.Analysis{RuleVersion: "deployment-pods/v1", Conclusion: "InsufficientEvidence"}
	if snapshot.Quality != api.EvidenceComplete && snapshot.Quality != api.EvidencePartial {
		return result
	}

	pods := slices.Clone(snapshot.Pods)
	slices.SortFunc(pods, func(a, b api.PodEvidence) int { return cmp.Compare(a.UID, b.UID) })
	scheduling := api.Candidate{Code: "SchedulingBlocked"}
	imagePull := api.Candidate{Code: "ImagePullBlocked"}
	for _, pod := range pods {
		if pod.Inactive {
			continue
		}
		addEvidence(&scheduling, pod.UID, pod.SchedulingBlocked, pod.Scheduled)
		addEvidence(&imagePull, pod.UID, pod.ImagePullBlocked, pod.Ready)
	}
	for _, candidate := range []api.Candidate{scheduling, imagePull} {
		if candidate.ObservedSupport > 0 {
			result.Candidates = append(result.Candidates, candidate)
		}
	}
	if len(result.Candidates) > 0 {
		result.Conclusion = "Unconfirmed"
		slices.SortStableFunc(result.Candidates, func(a, b api.Candidate) int {
			return cmp.Compare(b.ObservedSupport, a.ObservedSupport)
		})
	}
	return result
}

func addEvidence(candidate *api.Candidate, pod types.UID, supports, counters bool) {
	if supports {
		candidate.ObservedSupport++
		if len(candidate.SupportingPods) < maxReferences {
			candidate.SupportingPods = append(candidate.SupportingPods, pod)
		}
	} else if counters && len(candidate.CounterEvidencePods) < maxReferences {
		candidate.CounterEvidencePods = append(candidate.CounterEvidencePods, pod)
	}
}
