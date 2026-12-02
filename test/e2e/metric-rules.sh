verify_metric_rules() {
  local metric_target_uid metric_previous_leader metric_previous_scan
  metric_target_uid="$(kube -n workloads get deployment scale-fixture -o jsonpath='{.metadata.uid}')"
  kube -n workloads patch reliabilityreport namespace-overview --type=merge -p '
    {"spec":{"metricRules":[{"name":"scale-fixture-budget","version":"v1","targetName":"scale-fixture",
      "slo":{"objectiveBPS":9990,"shortSeconds":60,"longSeconds":120,
        "shortBurnMilli":4000,"longBurnMilli":4000,"minRequests":200}}]}}'
  metric_alert_present() {
    report | jq -e --arg uid "$metric_target_uid" '
      any(.status.conditions[]?; .type == "MetricsReady" and .status == "True") and
      (.status.metricEventKeys | length) == 1 and
      all(.status.outbox.pending[]?; .rule != "metric.scale-fixture-budget") and
      any(.status.metricAssessments[]?; .name == "scale-fixture-budget" and .target.uid == $uid and
        .state == "Firing" and .shortBurnMilli == 5000 and .longBurnMilli == 5000 and .dataThrough != null)' >/dev/null &&
    kube -n workloads get reliabilityevents -o json | jq -e --arg uid "$metric_target_uid" '
      [.items[].spec.event | select(.rule == "metric.scale-fixture-budget" and .target.uid == $uid and
        .ruleVersion == "v1" and .type == "fault.detected")] | length == 1' >/dev/null
  }
  wait_for_sli metric_alert_present 75
  metric_previous_leader="$(holder)"
  kube -n reliability-system delete pods -l app.kubernetes.io/name=kubeoperator --wait=false
  metric_leader_replaced() {
    local current_leader
    current_leader="$(holder)"
    [[ -n "$current_leader" && "$current_leader" != "$metric_previous_leader" ]]
  }
  wait_until metric_leader_replaced
  metric_previous_scan="$(report | jq -er .status.observedAt)"
  metric_alert_resumed() {
    report | jq -e --arg previous "$metric_previous_scan" '.status.observedAt > $previous' >/dev/null &&
      metric_alert_present
  }
  wait_until metric_alert_resumed
  printf 'Kind passed: continuous multi-window evaluation from Prometheus and one durable SLO alert across restart.\n'
}
