package v1alpha1

import (
	"encoding/json"
	"testing"
)

func TestActionRequestSpecWireFormat(t *testing.T) {
	const scale = `{"clusterID":"cluster","targetName":"backend","targetUID":"deployment-uid","expectedResourceVersion":"123","replicas":3,"idempotencyKey":"scale-key","dryRun":false,"expiresAt":"2026-12-01T00:00:00Z"}`
	const rollback = `{"clusterID":"cluster","targetName":"backend","targetUID":"deployment-uid","expectedResourceVersion":"124","replicas":0,"idempotencyKey":"rollback-key","dryRun":false,"expiresAt":"2026-12-01T00:00:00Z","operation":"DeploymentRollback","rollback":{"replicaSetName":"backend-revision","replicaSetUID":"replicaset-uid","revision":2,"templateDigest":"b4c6a3a06984e87ac116a7b086535fd740dcb40906e67620362f96e9a79a2b51"}}`
	for _, scenario := range []struct {
		name string
		wire string
	}{
		{name: "legacy scale digest preimage", wire: scale},
		{name: "rollback intent", wire: rollback},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			var spec ActionRequestSpec
			if err := json.Unmarshal([]byte(scenario.wire), &spec); err != nil {
				t.Fatal(err)
			}
			wire, err := json.Marshal(spec)
			if err != nil {
				t.Fatal(err)
			}
			if string(wire) != scenario.wire {
				t.Fatalf("request spec changed its canonical JSON:\nwant %s\n got %s", scenario.wire, wire)
			}
		})
	}
}

func TestActionRequestDeepCopyKeepsRecoveryStateIndependent(t *testing.T) {
	request := &ActionRequest{
		Spec: ActionRequestSpec{Rollback: &RollbackIntent{Revision: 3}},
		Status: ActionRequestStatus{
			Resolution:     &ActionResolutionRecord{Epoch: 3},
			BusinessPolicy: &BusinessSLIPolicy{MinRequests: 10},
			BusinessEvidence: &BusinessSLIEvidence{
				Baseline: &SLIWindow{Requests: 5}, PostAction: &SLIWindow{Requests: 10},
			},
		},
	}
	copy := request.DeepCopy()
	copy.Spec.Rollback.Revision++
	copy.Status.Resolution.Epoch++
	copy.Status.BusinessPolicy.MinRequests++
	copy.Status.BusinessEvidence.Baseline.Requests++
	copy.Status.BusinessEvidence.PostAction.Requests++
	if request.Spec.Rollback.Revision != 3 || request.Status.Resolution.Epoch != 3 ||
		request.Status.BusinessPolicy.MinRequests != 10 || request.Status.BusinessEvidence.Baseline.Requests != 5 ||
		request.Status.BusinessEvidence.PostAction.Requests != 10 {
		t.Fatalf("copy mutated original recovery state: %#v", request)
	}
}
