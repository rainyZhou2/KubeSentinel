install_query_certificate() {
  cat > "$state/query-openssl.cnf" <<'CONFIG'
[req]
distinguished_name = subject
x509_extensions = extensions
prompt = no
[subject]
CN = kubeoperator-query.reliability-system.svc
[extensions]
subjectAltName = DNS:kubeoperator-query.reliability-system.svc,DNS:localhost
CONFIG
  (
    umask 077
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 -config "$state/query-openssl.cnf" \
      -out "$state/query.crt" -keyout "$state/query.key" 2> "$state/query-openssl.log"
  )
  kube -n reliability-system create secret tls query-serving-tls --cert="$state/query.crt" --key="$state/query.key"
}

query_forward_to() {
  local pod="$1"
  if [[ -n "${query_forward:-}" ]]; then
    kill "$query_forward" 2>/dev/null || true
    wait "$query_forward" 2>/dev/null || true
  fi
  kubectl --context "kind-$cluster" -n reliability-system port-forward --address 127.0.0.1 "pod/$pod" :8443 \
    > "$state/query-forward.log" 2>&1 &
  query_forward=$!
  local deadline=$((SECONDS + 15))
  until query_port="$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\) -> 8443$/\1/p' "$state/query-forward.log")" && [[ -n "$query_port" ]]; do
    if (( SECONDS >= deadline )) || ! kill -0 "$query_forward" 2>/dev/null; then
      cat "$state/query-forward.log" >&2
      return 1
    fi
    sleep 1
  done
}

query_call() {
  local expected="$1" method="$2" path="$3" token="${4:-}" body="${5:-}" status
  local flags=(--silent --show-error --ipv4 --max-time 24 --cacert "$state/query.crt" --request "$method" --output "$state/query-response.json" --write-out '%{http_code}')
  if [[ -n "$token" ]]; then
    flags+=(-H "Authorization: Bearer $token")
  fi
  if [[ -n "$body" ]]; then
    flags+=(-H 'Content-Type: application/json' --data "$body")
  fi
  status="$(curl "${flags[@]}" "https://localhost:$query_port$path")"
  if [[ "$status" != "$expected" ]]; then
    printf 'Query %s %s returned %s, expected %s\n' "$method" "$path" "$status" "$expected" >&2
    cat "$state/query-response.json" >&2
    return 1
  fi
}

verify_readonly_query() {
  local pods allowed_token denied_token reader_account query_account first_uid version cursor action_id incident_id
  pods="$(kube -n reliability-system get pods -l app.kubernetes.io/name=kubeoperator-query -o json)"
  jq -e '.items | length == 2 and ([.[].spec.nodeName] | unique | length) == 2 and
    all(.[]; .spec.automountServiceAccountToken == false and all(.spec.volumes[]; (.name | startswith("kube-api-access")) | not))' <<< "$pods" >/dev/null
  kube -n workloads create serviceaccount query-caller
  kube -n workloads create serviceaccount query-denied
  kube -n workloads create rolebinding query-caller --role=kubeoperator-query-reader --serviceaccount=workloads:query-caller
  kube -n outside create role query-outside-access --verb=list --resource=deployments.apps
  kube -n outside create rolebinding query-outside-access --role=query-outside-access --serviceaccount=workloads:query-caller
  reader_account="system:serviceaccount:workloads:query-caller"
  query_account="system:serviceaccount:reliability-system:kubeoperator-query"
  [[ "$(kube -n outside auth can-i --as="$reader_account" list deployments.apps)" == yes ]]
  [[ "$(kube -n workloads auth can-i --as="$reader_account" update deployments.apps/scale-fixture --subresource=scale || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$reader_account" get secrets || true)" == no ]]
  [[ "$(kube -n workloads auth can-i --as="$query_account" list deployments.apps || true)" == no ]]
  allowed_token="$(kube -n workloads create token query-caller --duration=10m)"
  denied_token="$(kube -n workloads create token query-denied --duration=10m)"
  kube -n workloads create deployment query-page-fixture --image="$fixture_image"
  query_forward_to "$(jq -r '.items[0].metadata.name' <<< "$pods")"

  query_call 200 GET /v1/capabilities
  jq -e '.mode == "ObserveOnly" and .clusterId == "kind-e2e" and .openapi == "/v1/openapi.json"' "$state/query-response.json" >/dev/null
  query_call 200 GET /v1/openapi.json
  jq -e '.openapi | startswith("3.")' "$state/query-response.json" >/dev/null
  query_call 401 GET '/v1/resources?namespace=workloads'
  jq -e '.code == "unauthorized" and .requestId != ""' "$state/query-response.json" >/dev/null
  query_call 401 GET '/v1/resources?namespace=workloads' invalid-fixture-bearer
  query_call 403 GET '/v1/resources?namespace=workloads' "$denied_token"
  query_call 403 GET '/v1/resources?namespace=outside' "$allowed_token"
  query_call 405 DELETE '/v1/resources/scale-fixture?namespace=workloads' "$allowed_token"

  query_call 200 GET '/v1/resources?namespace=workloads&limit=1' "$allowed_token"
  jq -e '(.items | length) == 1 and .nextCursor != "" and .resourceVersion != ""' "$state/query-response.json" >/dev/null
  first_uid="$(jq -r '.items[0].target.uid' "$state/query-response.json")"
  version="$(jq -r '.resourceVersion' "$state/query-response.json")"
  cursor="$(jq -r '.nextCursor | @uri' "$state/query-response.json")"
  query_call 400 GET "/v1/incidents?namespace=workloads&limit=1&cursor=$cursor" "$allowed_token"
  query_forward_to "$(jq -r '.items[1].metadata.name' <<< "$pods")"
  query_call 200 GET "/v1/resources?namespace=workloads&limit=1&cursor=$cursor" "$allowed_token"
  jq -e --arg version "$version" --arg uid "$first_uid" '(.items | length) == 1 and .resourceVersion == $version and .items[0].target.uid != $uid' "$state/query-response.json" >/dev/null

  query_call 200 GET '/v1/resources/scale-fixture?namespace=workloads' "$allowed_token"
  jq -e '.target.name == "scale-fixture" and .target.tenant == "workloads" and .target.clusterId == "kind-e2e" and
    .desiredReplicas == 2 and (has("spec") | not)' "$state/query-response.json" >/dev/null
  query_call 200 POST /v1/topology/query "$allowed_token" '{"namespace":"workloads"}'
  jq -e '.clusterId == "kind-e2e" and any(.nodes[]; .name == "scale-fixture") and
    all(.nodes[]; .namespace == "workloads") and any(.edges[]; .type == "owns") and
    all(.unresolved[]; .targetKind != "Node" and .targetKind != "PersistentVolume")' "$state/query-response.json" >/dev/null

  query_call 200 GET '/v1/incidents?namespace=workloads' "$allowed_token"
  incident_id="$(jq -er '.items[0].id' "$state/query-response.json")"
  query_call 200 GET "/v1/incidents/$incident_id?namespace=workloads" "$allowed_token"
  jq -e --arg id "$incident_id" '.id == $id and (has("outbox") | not)' "$state/query-response.json" >/dev/null
  query_call 200 POST /v1/rca/analyze "$allowed_token" "$(jq -nc --arg id "$incident_id" '{namespace:"workloads",incidentId:$id}')"
  jq -e --arg id "$incident_id" '.incidentId == $id and .quality != ""' "$state/query-response.json" >/dev/null
  query_call 200 GET '/v1/events?namespace=workloads&limit=1' "$allowed_token"
  jq -e '.items[0].id != "" and .items[0].target.namespace == "workloads"' "$state/query-response.json" >/dev/null
  query_call 200 GET '/v1/report?namespace=workloads' "$allowed_token"
  jq -e '.namespace == "workloads" and (has("outbox") | not)' "$state/query-response.json" >/dev/null
  action_id="$(kube -n workloads get actionrequests -o json | jq -er '.items[] | select(.status.phase == "Applied") | .metadata.name')"
  query_call 200 GET "/v1/actions/$action_id?namespace=workloads" "$allowed_token"
  jq -e '.phase == "Applied" and .resourceVerification == "Verified" and (has("idempotencyKey") | not)' "$state/query-response.json" >/dev/null

  kube -n workloads delete rolebinding query-caller
  wait_until query_call 403 GET '/v1/resources?namespace=workloads' "$allowed_token"
  kube -n workloads delete deployment query-page-fixture --wait=false
  kill "$query_forward" 2>/dev/null || true
  wait "$query_forward" 2>/dev/null || true
  query_forward=""
  printf 'Kind passed: HTTPS queries, delegated RBAC and revocation, namespace isolation, projection, cross-replica pagination, and stored reliability data.\n'
}
