package incident

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
)

func Name(ref api.TargetRef, rule string) string {
	digest := sha256.Sum256([]byte(strings.Join([]string{
		ref.Tenant, ref.ClusterID, ref.APIVersion, ref.Kind, ref.Namespace, ref.Name, string(ref.UID), rule,
	}, "\x00")))
	return "inc-" + hex.EncodeToString(digest[:20])
}
