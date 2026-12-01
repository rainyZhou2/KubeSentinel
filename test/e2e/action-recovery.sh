create_resolution() {
  local request="$1" policy="$2" claim="$3" version="$4"
  local digest
  digest="$(printf '%s' "$request" | "$state/reliabilityctl" action digest)"
  jq -n --arg digest "$digest" --argjson request "$request" --argjson policy "$policy" --argjson claim "$claim" --arg version "$version" '
    {apiVersion:"reliability.kubeoperator.io/v1alpha1",kind:"ActionResolution",
     metadata:{namespace:"workloads",name:$request.metadata.name},
     spec:{requestUID:$request.metadata.uid,requestDigest:$digest,policyUID:$policy.metadata.uid,
           policyGeneration:$policy.metadata.generation,claimUID:$claim.metadata.uid,epoch:$claim.status.epoch,
           observedResourceVersion:$version,auditReference:"kind/uncertain-checkpoint",expiresAt:(now+180|todateiso8601)}}' |
    kube -n workloads --as="$resolver" create -f -
}

create_rollback_request() {
  local key="$1" preview="$2" target="$3" revision="$4" digest="$5" name
  name="$("$state/reliabilityctl" action name --namespace workloads --cluster-id kind-e2e --key "$key")"
  jq -n --arg name "$name" --arg key "$key" --arg digest "$digest" --argjson target "$target" --argjson preview "$preview" --argjson revision "$revision" '
    {apiVersion:"reliability.kubeoperator.io/v1alpha1",kind:"ActionRequest",
     metadata:{namespace:"workloads",name:$name},
     spec:{clusterID:"kind-e2e",targetName:$target.metadata.name,targetUID:$target.metadata.uid,
      expectedResourceVersion:$target.metadata.resourceVersion,replicas:0,idempotencyKey:$key,dryRun:$preview,
      expiresAt:(now+300|todateiso8601),operation:"DeploymentRollback",
      rollback:{replicaSetName:$revision.metadata.name,replicaSetUID:$revision.metadata.uid,
       revision:($revision.metadata.annotations["deployment.kubernetes.io/revision"]|tonumber),templateDigest:$digest}}}' |
    kube -n workloads --as="$submitter" create -f - -o name
}

install_recovery_prometheus() {
  local uid="$1"
  kube -n reliability-system apply -f - <<YAML
apiVersion: v1
kind: ConfigMap
metadata:
  name: recovery-prometheus
data:
  prometheus.yml: |
    global:
      evaluation_interval: 30s
    rule_files: [/etc/recovery/rules.yml]
  rules.yml: |
    groups:
      - name: deployment-sli
        interval: 30s
        rules:
          - record: kubeoperator:sli_requests:count30s
            expr: vector(200)
            labels: &target {namespace: workloads, deployment: scale-fixture, deployment_uid: "$uid"}
          - record: kubeoperator:sli_errors:count30s
            expr: vector(1)
            labels: *target
          - record: kubeoperator:sli_p95:milliseconds30s
            expr: vector(80)
            labels: *target
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: recovery-prometheus
spec:
  replicas: 1
  selector:
    matchLabels: {app: recovery-prometheus}
  template:
    metadata:
      labels: {app: recovery-prometheus}
    spec:
      containers:
        - name: prometheus
          image: $prometheus_image
          imagePullPolicy: Never
          args: [--config.file=/etc/recovery/prometheus.yml, --storage.tsdb.path=/prometheus]
          readinessProbe:
            httpGet: {path: /-/ready, port: 9090}
          volumeMounts:
            - {name: config, mountPath: /etc/recovery, readOnly: true}
      volumes:
        - name: config
          configMap: {name: recovery-prometheus}
---
apiVersion: v1
kind: Service
metadata:
  name: recovery-prometheus
spec:
  selector: {app: recovery-prometheus}
  ports:
    - {port: 9090, targetPort: 9090}
YAML
  kube -n reliability-system rollout status deployment/recovery-prometheus --timeout=60s --request-timeout=70s
}

wait_for_sli() {
  local predicate="$1" attempts="$2" attempt
  for ((attempt=0; attempt<attempts; attempt++)); do
    if "$predicate"; then
      return
    fi
    sleep 3
  done
  printf 'Timed out waiting for %s\n' "$predicate" >&2
  kube -n reliability-system logs deployment/recovery-prometheus --tail=30 >&2 || true
  return 1
}

verify_action_recovery() {
  local worker_account observer_account submitter approver resolver target original revision digest policy
  local uid claim_name claim stuck request rv_before rv_after patch preview rollback revision_name
  worker_account="system:serviceaccount:reliability-system:kubeoperator-scale-worker"
  observer_account="system:serviceaccount:reliability-system:kubeoperator-operator"
  submitter="system:serviceaccount:workloads:scale-submitter"
  approver="system:serviceaccount:workloads:scale-approver"
  resolver="system:serviceaccount:workloads:action-resolver"
  kube -n workloads create serviceaccount action-resolver
  kube -n workloads create rolebinding action-resolver --role=kubeoperator-action-resolver --serviceaccount=workloads:action-resolver
  [[ "$(kube -n workloads auth can-i --as="$worker_account" patch deployments.apps/scale-fixture)" == yes ]]
  [[ "$(kube -n workloads auth can-i --as="$worker_account" patch deployments.apps/other || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$observer_account" patch deployments.apps/scale-fixture || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$resolver" create actionresolutions)" == yes ]]
  [[ "$(kube -n workloads auth can-i --as="$resolver" patch scaleclaims --subresource=status || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$submitter" create actionresolutions || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$approver" create actionresolutions || true)" == no ]]
  [[ "$(kube -n outside auth can-i --as="$resolver" create actionresolutions || true)" == no ]]

  original="$(kube -n workloads get deployment scale-fixture -o json)"
  uid="$(jq -r '.metadata.uid' <<< "$original")"
  revision_name="$(kube -n workloads get replicasets -o json | jq -er --arg uid "$uid" '.items[] |
    select(.metadata.annotations["deployment.kubernetes.io/revision"] == "1" and any(.metadata.ownerReferences[]?; .uid == $uid and .controller)) | .metadata.name')"
  revision="$(kube -n workloads get replicaset "$revision_name" -o json)"
  digest="$(printf '%s' "$revision" | "$state/reliabilityctl" action rollback-digest)"
  install_recovery_prometheus "$uid"
  kube -n workloads set env deployment/scale-fixture RELEASE_REVISION=second
  kube -n workloads rollout status deployment/scale-fixture --timeout=90s --request-timeout=100s
  patch="$(jq -n --arg digest "$digest" '
    {spec:{cooldownSeconds:0,rollbackTargets:[{targetName:"scale-fixture",templateDigest:$digest}],
     businessSLI:{windowSeconds:60,minRequests:200,maxErrorRateBPS:100,maxP95Millis:100}}}')"
  policy="$(kube -n workloads patch scalepolicy deployment-scale --type=merge -p "$patch" -o json)"

  target="$(kube -n workloads get deployment scale-fixture -o json)"
  rv_before="$(jq -r '.metadata.resourceVersion' <<< "$target")"
  stuck="$(create_scale_request orphaned-checkpoint false "$target" 3)"
  request="$(kube -n workloads get "$stuck" -o json)"
  claim_name="$("$state/reliabilityctl" action claim-name --namespace workloads --cluster-id kind-e2e --target-uid "$uid")"
  claim="$(kube -n workloads get scaleclaim "$claim_name" -o json)"
  patch="$(jq -n --argjson request "$request" --argjson claim "$claim" '
    {status:{holderUID:$request.metadata.uid,holderName:$request.metadata.name,epoch:($claim.status.epoch+1)}}')"
  claim="$(kube -n workloads patch scaleclaim "$claim_name" --subresource=status --type=merge -p "$patch" -o json)"
  patch="$(jq -n --argjson claim "$claim" '{status:{phase:"Applying",epoch:$claim.status.epoch,applyStartedAt:(now-60|todateiso8601)}}')"
  kube -n workloads patch "$stuck" --subresource=status --type=merge -p "$patch"
  wait_until scale_request_status "$stuck" Unknown
  request="$(kube -n workloads get "$stuck" -o json)"
  create_resolution "$request" "$policy" "$claim" "$rv_before"
  kube -n workloads get "$stuck" -o json | jq -e '.status.resolution == null' >/dev/null
  kube -n workloads get scaleclaim "$claim_name" -o json | jq -e --argjson request "$request" '.status.holderUID == $request.metadata.uid' >/dev/null
  kube -n workloads --as="$resolver" delete actionresolution "$(jq -r .metadata.name <<< "$request")"
  kube -n workloads label deployment/scale-fixture reliability.kubeoperator.io/test-fence=changed
  target="$(kube -n workloads get deployment scale-fixture -o json)"
  rv_after="$(jq -r '.metadata.resourceVersion' <<< "$target")"
  [[ "$rv_after" != "$rv_before" ]]
  create_resolution "$request" "$policy" "$claim" "$rv_after"
  resolved_and_unlocked() {
    kube -n workloads get "$stuck" -o json | jq -e --arg version "$rv_after" '
      .status.phase == "Unknown" and .status.resolution.observedResourceVersion == $version' >/dev/null &&
    kube -n workloads get scaleclaim "$claim_name" -o json | jq -e '.status.holderUID == null' >/dev/null
  }
  wait_until resolved_and_unlocked

  local query_url='http://127.0.0.1:9090/api/v1/query?query=%7B__name__%3D~%22kubeoperator%3Asli_.%2A%22%7D%5B100s%5D'
  baseline_ready() {
    kube -n reliability-system exec deployment/recovery-prometheus -- wget -qO- "$query_url" |
      jq -e '.status == "success" and (.data.result | length) == 3 and
        all(.data.result[]; (.values[-3:] | map(.[0])) as $times |
          ($times | length) == 3 and ($times[1] - $times[0]) == 30 and ($times[2] - $times[1]) == 30)' >/dev/null
  }
  wait_for_sli baseline_ready 60
  target="$(kube -n workloads get deployment scale-fixture -o json)"
  preview="$(create_rollback_request rollback-preview true "$target" "$revision" "$digest")"
  wait_until scale_request_status "$preview" Planned
  kube -n workloads get deployment/scale-fixture -o json | jq -e 'any(.spec.template.spec.containers[0].env[]?; .name == "RELEASE_REVISION" and .value == "second")' >/dev/null
  rollback="$(create_rollback_request rollback-live false "$target" "$revision" "$digest")"
  approve_scale_request "$(kube -n workloads get "$rollback" -o json)" "$policy"
  rollback_verified() {
    kube -n workloads get "$rollback" -o json | jq -e '
      .status.phase == "Applied" and .status.resourceVerification == "Verified" and
      (.status.businessVerification == "Pending" or .status.businessVerification == "Healthy")' >/dev/null
  }
  wait_until rollback_verified
  kube -n workloads get deployment/scale-fixture -o json | jq -e --arg uid "$uid" '
    .metadata.uid == $uid and .spec.replicas == 2 and
    all(.spec.template.spec.containers[0].env[]?; .name != "RELEASE_REVISION")' >/dev/null
  business_sli_verified() {
    kube -n workloads get "$rollback" -o json | jq -e '
      .status.businessVerification == "Healthy" and .status.businessEvidence.baseline.requests >= 400 and
      .status.businessEvidence.postAction.requests >= 400 and .status.businessEvidence.postAction.p95Millis == 80' >/dev/null
  }
  wait_for_sli business_sli_verified 70
  printf 'Kind passed: authorized fenced resolution, pinned conditional rollback and independent Prometheus SLI evidence.\n'
}
