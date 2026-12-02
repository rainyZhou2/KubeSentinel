package action

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"k8s.io/apimachinery/pkg/types"
)

func RequestName(namespace, clusterID, idempotencyKey string) string {
	return identityName("act-", namespace+"\x00"+clusterID+"\x00"+idempotencyKey)
}

func NameForSpec(namespace string, spec api.ActionRequestSpec) string {
	if spec.Runbook != nil {
		return identityName("runact-", namespace+"\x00"+spec.ClusterID+"\x00"+spec.IdempotencyKey)
	}
	return RequestName(namespace, spec.ClusterID, spec.IdempotencyKey)
}

func ClaimName(namespace, clusterID string, targetUID types.UID) string {
	return identityName("scale-", namespace+"\x00"+clusterID+"\x00"+string(targetUID))
}

func identityName(prefix, input string) string {
	sum := sha256.Sum256([]byte(input))
	return prefix + hex.EncodeToString(sum[:28])
}

func Digest(request *api.ActionRequest) (string, error) {
	version := "deployment-scale.v1"
	if request.Spec.Operation == api.OperationRollback {
		version = "deployment-rollback.v1"
	}
	body, err := json.Marshal(struct {
		Version   string                `json:"version"`
		Namespace string                `json:"namespace"`
		Name      string                `json:"name"`
		Spec      api.ActionRequestSpec `json:"spec"`
	}{version, request.Namespace, request.Name, request.Spec})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(body)
	return hex.EncodeToString(sum[:]), nil
}
