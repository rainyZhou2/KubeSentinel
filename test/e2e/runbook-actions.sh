verify_runbook_actions() {
  local observer worker approver policy request run run_name request_name request_uid target_uid
  observer="system:serviceaccount:reliability-system:kubeoperator-operator"
  worker="system:serviceaccount:reliability-system:kubeoperator-scale-worker"
  approver="system:serviceaccount:workloads:scale-approver"
  [[ "$(kube -n workloads auth can-i --as="$observer" create actionrequests)" == yes ]]
  [[ "$(kube -n workloads auth can-i --as="$observer" create actionapprovals || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$observer" update deployments.apps/scale-fixture --subresource=scale || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$worker" get runbookruns)" == yes ]]
  [[ "$(kube -n workloads auth can-i --as="$worker" update runbookruns --subresource=status || true)" == no ]]

  kube -n workloads apply -f - <<'YAML'
apiVersion: reliability.kubeoperator.io/v1alpha1
kind: Runbook
metadata:
  name: remedy-scale
spec:
  version: v1
  deadlineSeconds: 1200
  steps: [InspectTarget, ExecuteAction]
  remediation:
    targetName: scale-fixture
    replicas: 3
YAML
  kube -n workloads patch reliabilitypolicy namespace-policy --type=merge     -p '{"spec":{"mode":"RuleDriven","eventTypes":["risk.detected"],"rules":["deployment.single_replica"],"runbookRef":"remedy-scale"}}'
  target_uid="$(kube -n workloads get deployment scale-fixture -o jsonpath='{.metadata.uid}')"
  kube -n workloads scale deployment scale-fixture --replicas=1
  kube -n workloads rollout status deployment/scale-fixture --timeout=90s --request-timeout=100s

  bound_run() {
    kube -n workloads get runbookruns -o json | jq -er --arg uid "$target_uid" '
      [.items[] | select(.spec.template.name == "remedy-scale" and .spec.target.uid == $uid)] |
      if length == 1 and .[0].status.phase == "WaitingApproval" and .[0].status.action.uid != null
      then .[0] else empty end'
  }
  wait_until bound_run >/dev/null
  run="$(bound_run)"
  run_name="$(jq -r .metadata.name <<< "$run")"
  request_name="$(jq -r .status.action.name <<< "$run")"
  request_uid="$(jq -r .status.action.uid <<< "$run")"
  request="$(kube -n workloads get actionrequest "$request_name" -o json)"
  jq -e --argjson run "$run" '.metadata.uid == $run.status.action.uid and .spec.runbook.uid == $run.metadata.uid and
    .spec.runbook.name == $run.metadata.name and .spec.runbook.slot == "Primary" and .status.phase == null' <<< "$request" >/dev/null

  kube -n reliability-system delete pods -l app.kubernetes.io/name=kubeoperator --wait=false
  kube -n reliability-system rollout status deployment/kubeoperator-operator --timeout=90s --request-timeout=100s
  [[ "$(kube -n workloads get deployment scale-fixture -o jsonpath='{.spec.replicas}')" == 1 ]]
  [[ "$(kube -n workloads get actionrequest "$request_name" -o jsonpath='{.metadata.uid}')" == "$request_uid" ]]
  policy="$(kube -n workloads patch scalepolicy deployment-scale --type=merge -p '{"spec":{"maxIncrease":2}}' -o json)"
  approve_scale_request "$request" "$policy"

  runbook_verified() {
    kube -n workloads get runbookrun "$run_name" -o json | jq -e --arg uid "$request_uid" '
      .status.phase == "Succeeded" and .status.businessVerification == "Healthy" and
      .status.action.uid == $uid and .status.action.resourceVerification == "Verified" and
      .status.action.businessVerification == "Healthy"' >/dev/null
  }
  wait_for_sli runbook_verified 70
  kube -n workloads get actionrequest "$request_name" -o json | jq -e '
    .status.claimUID != null and .status.resourceVerifiedAt != null and
    .status.businessEvidence.postAction.start > .status.resourceVerifiedAt' >/dev/null
  kube -n workloads get deployment scale-fixture -o json | jq -e --arg uid "$target_uid" '
    .metadata.uid == $uid and .spec.replicas == 3 and .status.availableReplicas == 3' >/dev/null
  kube -n workloads get actionrequests -o json | jq -e --arg run "$run_name" --arg uid "$request_uid" '
    [.items[] | select(.spec.runbook.name == $run) | .metadata.uid] == [$uid]' >/dev/null
  printf 'Kind passed: event-driven Runbook, persistent approval wait, one approved action, and resource and business verification.\n'
}
