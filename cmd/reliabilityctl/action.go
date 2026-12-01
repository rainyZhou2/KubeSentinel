package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strings"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	"github.com/rainyZhou2/KubeOperator/internal/action"
	"github.com/rainyZhou2/KubeOperator/plugins/kubernetes"
	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
)

const actionUsage = "usage: reliabilityctl action {name|digest|claim-name|rollback-digest}"

func runActions(args []string, input io.Reader, output, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New(actionUsage)
	}
	switch args[0] {
	case "claim-name":
		flags := flag.NewFlagSet("action claim-name", flag.ContinueOnError)
		flags.SetOutput(stderr)
		namespace := flags.String("namespace", "", "Namespace of the Deployment")
		clusterID := flags.String("cluster-id", "", "Stable cluster identity")
		uid := flags.String("target-uid", "", "Live Deployment UID")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 || len(validation.IsDNS1123Label(*namespace)) != 0 ||
			len(validation.IsDNS1123Subdomain(*clusterID)) != 0 || len(*uid) > 128 || strings.TrimSpace(*uid) == "" {
			return errors.New("provide an explicit namespace, cluster ID and Deployment UID")
		}
		_, err := fmt.Fprintln(output, action.ClaimName(*namespace, *clusterID, types.UID(*uid)))
		return err
	case "rollback-digest":
		if len(args) != 1 {
			return errors.New("usage: reliabilityctl action rollback-digest < replicaset.json")
		}
		var revision appsv1.ReplicaSet
		if err := json.NewDecoder(io.LimitReader(input, 1<<20)).Decode(&revision); err != nil {
			return fmt.Errorf("read ReplicaSet JSON: %w", err)
		}
		if revision.APIVersion != appsv1.SchemeGroupVersion.String() || revision.Kind != "ReplicaSet" || revision.UID == "" {
			return errors.New("provide an apps/v1 ReplicaSet with its server-assigned UID")
		}
		digest, err := kubernetes.RollbackTemplateDigest(revision.Spec.Template)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(output, digest)
		return err
	case "name":
		flags := flag.NewFlagSet("action name", flag.ContinueOnError)
		flags.SetOutput(stderr)
		namespace := flags.String("namespace", "", "Namespace of the ActionRequest")
		clusterID := flags.String("cluster-id", "", "Stable cluster identity")
		key := flags.String("key", "", "ActionRequest idempotency key")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 || len(validation.IsDNS1123Label(*namespace)) != 0 ||
			len(validation.IsDNS1123Subdomain(*clusterID)) != 0 || len(*key) > 128 || strings.TrimSpace(*key) == "" {
			return errors.New("provide an explicit namespace, cluster ID and idempotency key (1–128 characters)")
		}
		_, err := fmt.Fprintln(output, action.RequestName(*namespace, *clusterID, *key))
		return err
	case "digest":
		if len(args) != 1 {
			return errors.New("usage: reliabilityctl action digest < request.json")
		}
		decoder := json.NewDecoder(io.LimitReader(input, 64<<10))
		var request api.ActionRequest
		if err := decoder.Decode(&request); err != nil {
			return fmt.Errorf("read ActionRequest JSON: %w", err)
		}
		if request.APIVersion != api.GroupVersion.String() || request.Kind != "ActionRequest" ||
			request.Namespace == "" || request.Name == "" || request.Spec.IdempotencyKey == "" || request.Spec.ClusterID == "" ||
			request.Name != action.RequestName(request.Namespace, request.Spec.ClusterID, request.Spec.IdempotencyKey) {
			return errors.New("provide an ActionRequest with its canonical name and namespace")
		}
		digest, err := action.Digest(&request)
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(output, digest)
		return err
	default:
		return errors.New(actionUsage)
	}
}
