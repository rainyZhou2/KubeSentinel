create_scale_request() {
  local key="$1" preview="$2" target="$3"
  local name replicas="${4:-2}"
  name="$("$state/reliabilityctl" action name --namespace workloads --cluster-id kind-e2e --key "$key")"
  jq -n --arg name "$name" --arg key "$key" --argjson target "$target" --argjson preview "$preview" --argjson replicas "$replicas" '
    {apiVersion:"reliability.kubeoperator.io/v1alpha1", kind:"ActionRequest",
     metadata:{namespace:"workloads",name:$name},
     spec:{clusterID:"kind-e2e",targetName:$target.metadata.name,targetUID:$target.metadata.uid,
           expectedResourceVersion:$target.metadata.resourceVersion,replicas:$replicas,idempotencyKey:$key,
           dryRun:$preview,expiresAt:(now+300|todateiso8601)}}' |
    kube -n workloads --as="$submitter" create -f - -o name
}

approve_scale_request() {
  local request="$1" policy="$2"
  local digest
  digest="$(printf '%s' "$request" | "$state/reliabilityctl" action digest)"
  jq -n --arg digest "$digest" --argjson request "$request" --argjson policy "$policy" '
    {apiVersion:"reliability.kubeoperator.io/v1alpha1",kind:"ActionApproval",
     metadata:{namespace:"workloads",name:$request.metadata.name},
     spec:{requestUID:$request.metadata.uid,requestDigest:$digest,policyUID:$policy.metadata.uid,
           policyGeneration:$policy.metadata.generation,expiresAt:(now+180|todateiso8601)}}' |
    kube -n workloads --as="$approver" create -f -
}

scale_request_status() {
  kube -n workloads get "$1" -o json |
    jq -e --arg phase "$2" --arg verification "${3:-}" '
      .status.phase == $phase and
      ($verification == "" or (.status.resourceVerification == $verification and .status.businessVerification == "Unknown"))' >/dev/null
}

verify_guarded_scale() {
  local observer_account worker_account submitter approver target policy preview first second current first_phase second_phase
  observer_account="system:serviceaccount:reliability-system:kubeoperator-operator"
  worker_account="system:serviceaccount:reliability-system:kubeoperator-scale-worker"
  submitter="system:serviceaccount:workloads:scale-submitter"
  approver="system:serviceaccount:workloads:scale-approver"
  kube -n workloads create serviceaccount scale-submitter
  kube -n workloads create serviceaccount scale-approver
  kube -n workloads create rolebinding scale-submitter --role=kubeoperator-action-submitter --serviceaccount=workloads:scale-submitter
  kube -n workloads create rolebinding scale-approver --role=kubeoperator-action-approver --serviceaccount=workloads:scale-approver
  [[ "$(kube -n workloads auth can-i --as="$worker_account" update deployments.apps/scale-fixture --subresource=scale)" == yes ]]
  [[ "$(kube -n workloads auth can-i --as="$worker_account" update deployments.apps/other --subresource=scale || true)" == no ]]
  [[ "$(kube -n outside auth can-i --as="$worker_account" update deployments.apps/scale-fixture --subresource=scale || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$worker_account" update deployments.apps/scale-fixture || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$observer_account" update deployments.apps/scale-fixture --subresource=scale || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$worker_account" create actionapprovals || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$submitter" create actionapprovals || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$approver" create actionrequests || true)" == no ]]
  kube -n reliability-system get pods -l app.kubernetes.io/name=kubeoperator-scale-worker -o json |
    jq -e '[.items[].spec.nodeName] | unique | length == 2' >/dev/null

  jq -n --arg image "$fixture_image" '
    {apiVersion:"apps/v1",kind:"Deployment",metadata:{name:"scale-fixture",annotations:{"reliability.kubeoperator.io/scale-owner":"manual",
     "reliability.kubeoperator.io/rollout-owner":"manual"}},
     spec:{replicas:1,strategy:{type:"RollingUpdate",rollingUpdate:{maxUnavailable:0,maxSurge:1}},selector:{matchLabels:{app:"scale-fixture"}},template:{metadata:{labels:{app:"scale-fixture"}},
           spec:{containers:[{name:"fixture",image:$image,imagePullPolicy:"Never"}]}}}}' |
    kube -n workloads create -f -
  kube -n workloads rollout status deployment/scale-fixture --timeout=90s --request-timeout=100s
  policy="$(kube -n workloads create -f - -o json <<'YAML'
apiVersion: reliability.kubeoperator.io/v1alpha1
kind: ScalePolicy
metadata:
  name: deployment-scale
spec:
  clusterID: kind-e2e
  enabled: true
  allowedTargets: [scale-fixture]
  maxReplicas: 3
  maxIncrease: 1
  cooldownSeconds: 30
YAML
)"
  target="$(kube -n workloads get deployment scale-fixture -o json)"
  preview="$(create_scale_request preview true "$target")"
  wait_until scale_request_status "$preview" Planned
  [[ "$(kube -n workloads get deployment scale-fixture -o jsonpath='{.spec.replicas}')" == 1 ]]
  first="$(create_scale_request actual-one false "$target")"
  second="$(create_scale_request actual-two false "$target")"
  kube -n reliability-system delete pods -l app.kubernetes.io/name=kubeoperator-scale-worker --wait=false
  kube -n workloads get "$first" -o json | jq -e '.status.phase == null' >/dev/null
  approve_scale_request "$(kube -n workloads get "$first" -o json)" "$policy"
  approve_scale_request "$(kube -n workloads get "$second" -o json)" "$policy"
  scale_result_matches() {
    first_phase="$(kube -n workloads get "$first" -o jsonpath='{.status.phase}')"
    second_phase="$(kube -n workloads get "$second" -o jsonpath='{.status.phase}')"
    if [[ "$first_phase" == Applied && "$second_phase" == Rejected ]]; then
      scale_request_status "$first" Applied Verified
    elif [[ "$second_phase" == Applied && "$first_phase" == Rejected ]]; then
      scale_request_status "$second" Applied Verified
    else
      return 1
    fi
  }
  wait_until scale_result_matches
  current="$(kube -n workloads get deployment scale-fixture -o json)"
  jq -e --argjson target "$target" '.metadata.uid == $target.metadata.uid and .spec.replicas == 2 and .status.availableReplicas == 2' <<< "$current" >/dev/null
  claim_released() {
    kube -n workloads get scaleclaims -o json | jq -e '
      .items | length == 1 and .[0].status.epoch == 1 and .[0].status.lastAppliedAt != null and
      .[0].status.holderUID == null' >/dev/null
  }
  wait_until claim_released
  printf 'Kind passed: isolated scale RBAC, two workers, real dry-run, approval across worker restart, competing intents and independent rollout verification.\n'
}
