#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"
kind_bin="${KIND:-kind}"
node_image="${KIND_NODE_IMAGE:-kindest/node:v1.35.0}"
fixture_image="${FIXTURE_IMAGE:-redis:7.2.11-alpine}"
prometheus_image="${PROMETHEUS_IMAGE:-prom/prometheus:v3.5.0}"
cluster="kubeoperator-e2e-$$"
image="${OPERATOR_IMAGE:-kubeoperator:e2e-$$}"
state="$(mktemp -d)"
export KUBECONFIG="$state/kubeconfig"

if "$kind_bin" get clusters | awk -v name="$cluster" '$0 == name { found=1 } END { exit !found }'; then
  rmdir "$state"
  printf 'Test cluster already exists: %s\n' "$cluster" >&2
  exit 1
fi

kube() {
  kubectl --context "kind-$cluster" --request-timeout=10s "$@"
}

cleanup() {
  code="$?"
  if [[ -n "${query_forward:-}" ]]; then
    kill "$query_forward" 2>/dev/null || true
    wait "$query_forward" 2>/dev/null || true
  fi
  if (( code != 0 )); then
    kube -n reliability-system get pods -o wide >&2 || true
    kube -n reliability-system logs -l app.kubernetes.io/name=kubeoperator --tail=80 --prefix >&2 || true
    kube -n reliability-system logs -l app.kubernetes.io/name=kubeoperator-scale-worker --tail=80 --prefix >&2 || true
    kube -n reliability-system logs -l app.kubernetes.io/name=kubeoperator-query --tail=40 --prefix >&2 || true
    kube -n workloads get deployments,pods,pvc,incidents.reliability.kubeoperator.io,reliabilityreports.reliability.kubeoperator.io >&2 || true
    kube -n workloads get runbookruns,actionrequests,scaleclaims -o wide >&2 || true
    kube -n workloads get reliabilityreports.reliability.kubeoperator.io namespace-overview -o yaml >&2 || true
    kube -n workloads get resourcequota kubeoperator-event-journal -o yaml >&2 || true
    kube -n workloads get events --sort-by=.lastTimestamp >&2 || true
  fi
  "$kind_bin" delete cluster --name "$cluster" || true
  if [[ -z "${OPERATOR_IMAGE:-}" ]]; then
    docker image rm "$image" >/dev/null 2>&1 || true
  fi
  rm -rf "$state"
}
trap cleanup EXIT

cat > "$state/kind.yaml" <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    kubeadmConfigPatches:
      - |
        kind: ClusterConfiguration
        controllerManager:
          extraArgs:
            resource-quota-sync-period: "10s"
  - role: worker
  - role: worker
YAML

if [[ -z "${OPERATOR_IMAGE:-}" ]]; then
  docker build -t "$image" .
fi
if ! docker image inspect "$fixture_image" >/dev/null 2>&1; then
  docker pull "$fixture_image"
fi
if ! docker image inspect "$prometheus_image" >/dev/null 2>&1; then
  docker pull "$prometheus_image"
fi
"$kind_bin" create cluster --name "$cluster" --kubeconfig "$KUBECONFIG" --config "$state/kind.yaml" --image "$node_image" --wait 2m
"$kind_bin" load docker-image --name "$cluster" "$image" "$fixture_image" "$prometheus_image"

go build -o "$state/reliabilityctl" ./cmd/reliabilityctl
kube create namespace workloads
kube create namespace outside
kube create namespace reliability-system
source "$root/test/e2e/query.sh"
install_query_certificate
kube apply -f charts/kubeoperator/crds/
kube wait --for=condition=Established --timeout=45s -f charts/kubeoperator/crds/
helm upgrade --install kubeoperator charts/kubeoperator --kube-context "kind-$cluster" --namespace reliability-system \
  --create-namespace --set-string "image=$image" --set-string imagePullPolicy=Never --set-string clusterID=kind-e2e \
  --set-string watchNamespace=workloads --set reportIntervalSeconds=30 --set events.pullEnabled=true --set-string events.ackWindow=3s --set-string unavailableFor=8s --set-string recheck=5s \
  --set scaleWorker.enabled=true --set runbookActions.enabled=true --set-string 'scaleWorker.targets[0]=scale-fixture' \
  --set-string 'scaleWorker.rollbackTargets[0]=scale-fixture' --set-string 'scaleWorker.prometheusURL=http://recovery-prometheus.reliability-system.svc:9090' \
  --set-string reportPrometheusURL=http://recovery-prometheus.reliability-system.svc:9090 \
  --set query.enabled=true --set-string query.tlsSecret=query-serving-tls --wait --timeout 2m
kube -n reliability-system get pods -l app.kubernetes.io/name=kubeoperator -o json |
  jq -e '[.items[].spec.nodeName] | unique | length == 2' >/dev/null

account=system:serviceaccount:reliability-system:kubeoperator-operator
require_permission() {
  local expected="$1"
  shift
  local answer
  answer="$(kube auth can-i --as="$account" "$@")" || [[ "$answer" == no ]]
  [[ "$answer" == "$expected" ]]
}
require_permission yes get deployments.apps -n workloads
require_permission yes list replicasets.apps -n workloads
require_permission yes list pods -n workloads
require_permission no list pods -n outside
require_permission no patch pods -n workloads
require_permission no create eventreceipts.reliability.kubeoperator.io -n workloads
require_permission no patch deployments.apps -n workloads
kube -n workloads create serviceaccount delivery-reader
kube -n workloads create rolebinding delivery-reader --role=kubeoperator-event-consumer --serviceaccount=workloads:delivery-reader
consumer_account=system:serviceaccount:workloads:delivery-reader
[[ "$(kube auth can-i --as="$consumer_account" create eventreceipts.reliability.kubeoperator.io -n workloads)" == yes ]]
[[ "$(kube auth can-i --as="$consumer_account" update eventdeliveries.reliability.kubeoperator.io --subresource=status -n workloads || true)" == no ]]
[[ "$(kube auth can-i --as="$consumer_account" create eventreceipts.reliability.kubeoperator.io -n outside || true)" == no ]]
require_permission no get nodes -n workloads
require_permission no get persistentvolumes -n workloads
require_permission no list services -n workloads
require_permission yes update reliabilityreports.reliability.kubeoperator.io/namespace-overview --subresource=status -n workloads
require_permission no update reliabilityreports.reliability.kubeoperator.io/other --subresource=status -n workloads
require_permission no update reliabilityreports.reliability.kubeoperator.io/namespace-overview -n workloads
kube -n workloads get reliabilityreports.reliability.kubeoperator.io --field-selector metadata.name=namespace-overview --as="$account" >/dev/null
require_permission yes update incidents.reliability.kubeoperator.io --subresource=status -n workloads
require_permission no list deployments.apps -n outside
require_permission no get secrets -n workloads
require_permission no patch deployments.apps -n workloads
require_permission no update incidents.reliability.kubeoperator.io -n workloads
require_permission no update leases.coordination.k8s.io/other -n workloads

apply_fixture() {
  kube -n "$1" apply -f - <<'YAML'
apiVersion: apps/v1
kind: Deployment
metadata:
  name: availability-fixture
spec:
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: availability-fixture
  template:
    metadata:
      labels:
        app: availability-fixture
    spec:
      containers:
        - name: fixture
          image: kubeoperator-fixture:absent
          imagePullPolicy: Never
YAML
}

incident_matches() {
  kube -n workloads get incidents.reliability.kubeoperator.io -o json | jq -e \
    --arg phase "$1" --arg status "$2" --argjson count "$3" '
      (.items | length) == 1 and
      any(.items[]; .status.phase == $phase and .status.occurrences == $count and
        any(.status.conditions[]; .type == "Available" and .status == $status))' >/dev/null
}

investigation_matches() {
  kube -n workloads get incidents.reliability.kubeoperator.io -o json | jq -e \
    --argjson occurrence "$1" '
      any(.items[].status.investigation; .occurrence == $occurrence and .topology.quality == "Complete" and
        any(.topology.edges[]?; .owner.kind == "Deployment" and .dependent.kind == "ReplicaSet") and
        any(.topology.edges[]?; .owner.kind == "ReplicaSet" and .dependent.kind == "Pod") and
        .analysis.conclusion == "Unconfirmed" and any(.analysis.candidates[]?; .code == "ImagePullBlocked"))' >/dev/null
}

holder() {
  kube -n workloads get lease kubeoperator-observer -o jsonpath='{.spec.holderIdentity}'
}

wait_until() {
  local deadline=$((SECONDS + 90))
  while ! "$@"; do
    if (( SECONDS >= deadline )); then
      printf 'Timed out waiting for %s\n' "$*" >&2
      return 1
    fi
    sleep 1
  done
}

report() {
  kube -n workloads get reliabilityreports.reliability.kubeoperator.io namespace-overview -o json
}

report_matches() {
  report | jq -e --arg after "$1" '
    .status.observedAt > $after and
    any(.status.conditions[]?; .type == "Ready" and .status == "True") and
    any(.status.faults[]?; .code == "pod.crash_loop" and .target.name == "crash-fixture") and
    any(.status.risks[]?; .code == "deployment.single_replica" and .target.name == "availability-fixture")' >/dev/null
}

quota_ready() {
  kube -n workloads get resourcequota kubeoperator-event-journal -o json | jq -e '
    (.status.used // {}) as $used | all(.spec.hard | keys[]; $used[.] != null)' >/dev/null
}
wait_until quota_ready

if [[ "${KIND_SCENARIO:-all}" == metric-rules ]]; then
  source "$root/test/e2e/action-recovery.sh"
  source "$root/test/e2e/metric-rules.sh"
  kube -n workloads create deployment scale-fixture --image="$fixture_image"
  kube -n workloads rollout status deployment/scale-fixture --timeout=90s --request-timeout=100s
  install_recovery_prometheus "$(kube -n workloads get deployment scale-fixture -o jsonpath='{.metadata.uid}')"
  verify_metric_rules
  exit 0
fi

kube -n workloads apply -f - <<'YAML'
apiVersion: reliability.kubeoperator.io/v1alpha1
kind: Runbook
metadata:
  name: inspect
spec:
  version: v1
  deadlineSeconds: 60
  steps: [InspectTarget]
---
apiVersion: reliability.kubeoperator.io/v1alpha1
kind: ReliabilityPolicy
metadata:
  name: namespace-policy
spec:
  mode: RuleDriven
  eventTypes: [risk.detected]
  rules: [deployment.single_replica]
  runbookRef: inspect
YAML
apply_fixture outside
apply_fixture workloads
kube apply -f - <<YAML
apiVersion: v1
kind: PersistentVolume
metadata:
  name: topology-fixture
spec:
  storageClassName: ""
  capacity:
    storage: 8Mi
  accessModes: [ReadWriteOnce]
  persistentVolumeReclaimPolicy: Retain
  hostPath:
    path: /tmp/kubeoperator-e2e
    type: DirectoryOrCreate
---
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  namespace: workloads
  name: topology-fixture
spec:
  storageClassName: ""
  volumeName: topology-fixture
  accessModes: [ReadWriteOnce]
  resources:
    requests:
      storage: 8Mi
---
apiVersion: v1
kind: Pod
metadata:
  namespace: workloads
  name: crash-fixture
spec:
  containers:
    - name: crash
      image: "$fixture_image"
      imagePullPolicy: Never
      command: ["/bin/sh", "-c", "exit 42"]
---
apiVersion: v1
kind: Pod
metadata:
  namespace: workloads
  name: storage-fixture
spec:
  containers:
    - name: storage
      image: "$fixture_image"
      imagePullPolicy: Never
      command: ["/bin/sh", "-c", "sleep 3600"]
      volumeMounts:
        - name: storage
          mountPath: /test-storage
  volumes:
    - name: storage
      persistentVolumeClaim:
        claimName: topology-fixture
---
apiVersion: v1
kind: Service
metadata:
  namespace: workloads
  name: availability-fixture
spec:
  selector:
    app: availability-fixture
  ports:
    - port: 6379
YAML
wait_until report_matches ""
report_uid="$(report | jq -r .metadata.uid)"
report_observed="$(report | jq -r .status.observedAt)"
events() {
  kube -n workloads get reliabilityevents.reliability.kubeoperator.io -o json
}
events_match() {
  events | jq -e '
    any(.items[].spec.event; .type == "risk.detected" and .rule == "deployment.single_replica") and
    any(.items[].spec.event; .type == "fault.detected" and .rule == "pod.crash_loop") and
    any(.items[].spec.event; .type == "fault.detected" and .rule == "deployment.availability")' >/dev/null
}
wait_until events_match
risk_id="$(events | jq -r '.items[] | select(.spec.event.rule == "deployment.single_replica") | .metadata.name')"
[[ -n "$risk_id" ]]
pull_name="$risk_id-pull"
pull() {
  kube -n workloads get eventdeliveries.reliability.kubeoperator.io "$pull_name" -o json
}
pull_retried() { pull | jq -e --arg id "$risk_id" '.spec.eventID == $id and (.status.attempts // 0) >= 2' >/dev/null; }
run_matches() {
  kube -n workloads get runbookruns.reliability.kubeoperator.io -o json | jq -e --arg id "$risk_id" '
    [.items[] | select(.spec.eventID == $id)] |
    length == 1 and .[0].status.phase == "Succeeded" and .[0].status.businessVerification == "Unknown" and
    .[0].status.results[0].step == "InspectTarget"' >/dev/null
}
wait_until pull_retried
wait_until run_matches
pull_uid="$(pull | jq -r .metadata.uid)"
wait_until incident_matches Open False 1
wait_until investigation_matches 1
original_uid="$(kube -n workloads get incidents.reliability.kubeoperator.io -o jsonpath='{.items[0].metadata.uid}')"
leader="$(holder)"
[[ -n "$leader" ]]
kube -n reliability-system delete pod "${leader%%_*}" --wait=false
ack() {
  "$state/reliabilityctl" events ack --kubeconfig "$KUBECONFIG" --namespace workloads --delivery "$pull_name"
}
receipt_uid="$(ack | jq -r .metadata.uid)"
[[ -n "$receipt_uid" && "$(ack | jq -r .metadata.uid)" == "$receipt_uid" ]]
kube -n workloads set image deployment/availability-fixture "fixture=$fixture_image"
kube -n workloads rollout status deployment/availability-fixture --timeout=90s --request-timeout=100s
wait_until incident_matches Resolved True 1
next_leader="$(holder)"
[[ -n "$next_leader" && "$next_leader" != "$leader" ]]
pull_acknowledged() {
  pull | jq -e --arg uid "$pull_uid" '.metadata.uid == $uid and .status.phase == "Acknowledged" and .status.reason == "ReceiptCommitted"' >/dev/null
}
wait_until pull_acknowledged
run_matches
wait_until report_matches "$report_observed"
[[ "$(report | jq -r .metadata.uid)" == "$report_uid" ]]
topology_matches() {
  "$state/reliabilityctl" topology --kubeconfig "$KUBECONFIG" --cluster-id kind-e2e \
    --namespace workloads,outside --cluster-references | jq -e '
      (.results | length) == 2 and
      any(.results[].topology; .namespace == "workloads" and
        all(.nodes[]; (.namespace == "workloads" or .namespace == null)) and
        any(.edges[]; .type == "owns" and .from.kind == "Deployment") and
        any(.edges[]; .type == "routes_to" and .to.kind == "Pod") and
        any(.edges[]; .type == "runs_on" and .to.kind == "Node") and
        any(.edges[]; .type == "mounts" and .to.kind == "PersistentVolumeClaim") and
        any(.edges[]; .type == "bound_to" and .to.kind == "PersistentVolume"))' >/dev/null
}
wait_until topology_matches
[[ "$(kube -n workloads get incidents.reliability.kubeoperator.io -o jsonpath='{.items[0].metadata.uid}')" == "$original_uid" ]]

kube -n workloads set image deployment/availability-fixture fixture=kubeoperator-fixture:absent
wait_until incident_matches Open False 2
wait_until investigation_matches 2
kube -n workloads delete deployment availability-fixture
wait_until incident_matches Closed Unknown 2
kube -n outside get incidents.reliability.kubeoperator.io -o json | jq -e '.items | length == 0' >/dev/null
printf 'Kind passed: scoped RBAC, availability detection, recovery, recurrence, closure, ownership and RCA evidence, scope topology, baseline detection, risk reporting, durable event retry and ACK, local Runbook deduplication, and Lease failover.\n'

source "$root/test/e2e/scale.sh"
verify_guarded_scale
verify_readonly_query
source "$root/test/e2e/action-recovery.sh"
verify_action_recovery

source "$root/test/e2e/runbook-actions.sh"
verify_runbook_actions

source "$root/test/e2e/metric-rules.sh"
verify_metric_rules
