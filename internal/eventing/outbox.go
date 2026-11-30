package eventing

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	api "github.com/rainyZhou2/KubeOperator/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const maxPending = 128

var ErrOutboxFull = errors.New("reliability event outbox is full")
var ErrDedupCapacity = errors.New("reliability finding deduplication capacity is exhausted")

type Finding struct {
	Type       string
	Rule       string
	Version    string
	Target     api.TargetRef
	ObservedAt time.Time
}

func Record(outbox *api.Outbox, origin api.EventOrigin, findings ...Finding) error {
	if len(findings) > maxPending-len(outbox.Pending) {
		return ErrOutboxFull
	}
	if outbox.Sequence < 0 || outbox.Sequence > math.MaxInt64-int64(len(findings)) {
		return errors.New("reliability event sequence is exhausted")
	}
	for _, finding := range findings {
		outbox.Sequence++
		target := finding.Target
		key := fingerprint(finding)
		id := "evt-" + hash(string(origin.UID), strconv.FormatInt(outbox.Sequence, 10), key, finding.Type)
		at := metav1.NewTime(finding.ObservedAt.UTC())
		outbox.Pending = append(outbox.Pending, api.EventEnvelope{
			ID: id, SpecVersion: "1.0", Type: finding.Type, Time: at,
			Source:      "/clusters/" + target.ClusterID + "/namespaces/" + target.Namespace + "/" + origin.Kind + "/" + string(origin.UID),
			Subject:     target.Kind + "/" + target.Name + "/" + string(target.UID),
			Fingerprint: key, Rule: finding.Rule, RuleVersion: finding.Version,
			Target: target, Origin: origin, ObservedAt: at,
		})
	}
	return nil
}

func RecordFindings(outbox *api.Outbox, origin api.EventOrigin, findings []Finding, complete bool) error {
	prior := make(map[string]struct{}, len(outbox.Active))
	active := make(map[string]struct{}, len(findings))
	for _, key := range outbox.Active {
		prior[key] = struct{}{}
		if !complete {
			active[key] = struct{}{}
		}
	}
	var incoming []Finding
	for _, finding := range findings {
		key := fingerprint(finding)
		active[key] = struct{}{}
		if _, exists := prior[key]; !exists {
			prior[key] = struct{}{}
			incoming = append(incoming, finding)
		}
	}
	if len(active) > maxPending {
		return ErrDedupCapacity
	}
	slices.SortFunc(incoming, func(a, b Finding) int { return cmp.Compare(fingerprint(a), fingerprint(b)) })
	if err := Record(outbox, origin, incoming...); err != nil {
		return err
	}
	outbox.Active = make([]string, 0, len(active))
	for key := range active {
		outbox.Active = append(outbox.Active, key)
	}
	slices.Sort(outbox.Active)
	return nil
}

func fingerprint(finding Finding) string {
	t := finding.Target
	return "fp-" + hash(t.Tenant, t.ClusterID, t.APIVersion, t.Kind, t.Namespace, t.Name, string(t.UID), finding.Rule)
}

func hash(parts ...string) string {
	digest := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(digest[:20])
}
