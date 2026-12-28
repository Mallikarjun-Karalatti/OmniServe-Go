#!/usr/bin/env bash
set -euo pipefail

MEMBERSHIP_URL="${MEMBERSHIP_URL:-http://127.0.0.1:8090}"
GATEWAY_1_URL="${GATEWAY_1_URL:-http://127.0.0.1:8081}"
GATEWAY_2_URL="${GATEWAY_2_URL:-http://127.0.0.1:8082}"
WORKER_1_URL="${WORKER_1_URL:-http://127.0.0.1:9001}"
WEB_URL="${WEB_URL:-http://127.0.0.1:5175}"
AUTH_TOKEN="${OMNISERVE_MEMBERSHIP_TOKEN:-}"

AUTH_ARGS=()
if [[ -n "${AUTH_TOKEN}" ]]; then
  AUTH_ARGS=(-H "Authorization: Bearer ${AUTH_TOKEN}")
fi

cleanup() {
  # Best-effort restore so a failed smoke run does not leave the stack mutated.
  curl -sf -X POST "${WORKER_1_URL}/admin/fail" \
    -H "Content-Type: application/json" \
    -d '{"fail":false}' >/dev/null 2>&1 || true
  curl -sf -X DELETE "${MEMBERSHIP_URL}/v1/membership/members/Worker-3" \
    "${AUTH_ARGS[@]}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

wait_for_contains() {
  local url="$1"
  local expected="$2"
  local label="$3"
  local attempts=30
  for ((i = 1; i <= attempts; i++)); do
    if body="$(curl -sf "${url}")" && [[ "${body}" == *"${expected}"* ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "FAIL: timed out waiting for ${label} (${url}) to contain '${expected}'" >&2
  return 1
}

wait_for_absent() {
  local url="$1"
  local forbidden="$2"
  local label="$3"
  local attempts=30
  for ((i = 1; i <= attempts; i++)); do
    if body="$(curl -sf "${url}")" && [[ "${body}" != *"${forbidden}"* ]]; then
      return 0
    fi
    sleep 0.5
  done
  echo "FAIL: timed out waiting for ${label} (${url}) to drop '${forbidden}'" >&2
  return 1
}

echo "[1/6] Checking service health endpoints..."
for endpoint in \
  "${MEMBERSHIP_URL}/health" \
  "${GATEWAY_1_URL}/health" \
  "${GATEWAY_2_URL}/health" \
  "${WEB_URL}/health"; do
  curl -sf "${endpoint}" >/dev/null
  echo "  ok: ${endpoint}"
done

echo "[2/6] Verifying initial membership convergence across both gateways..."
for gw in "${GATEWAY_1_URL}" "${GATEWAY_2_URL}"; do
  wait_for_contains "${gw}/api/v1/workers" "Worker-1" "${gw}"
  wait_for_contains "${gw}/api/v1/workers" "Worker-2" "${gw}"
  echo "  ok: ${gw} lists Worker-1 and Worker-2"
done

echo "[3/6] Verifying non-streaming JSON completions on both gateways..."
for gw in "${GATEWAY_1_URL}" "${GATEWAY_2_URL}"; do
  resp="$(curl -sf -X POST "${gw}/v1/chat/completions" \
    -H "Content-Type: application/json" \
    -d '{"model":"synthetic-demo-model","messages":[{"role":"user","content":"smoke"}],"stream":false,"max_tokens":4}')"
  if [[ "${resp}" != *"synthetic"* ]]; then
    echo "FAIL: unexpected non-streaming response from ${gw}: ${resp}" >&2
    exit 1
  fi
  echo "  ok: ${gw} returned synthetic JSON completion"
done

echo "[4/6] Verifying SSE streaming and [DONE] via gateway-1 and web nginx proxy..."
for target in "${GATEWAY_1_URL}" "${WEB_URL}"; do
  sse="$(curl -sfN -X POST "${target}/v1/chat/completions" \
    -H "Content-Type: application/json" \
    -d '{"model":"synthetic-demo-model","messages":[{"role":"user","content":"stream smoke"}],"stream":true,"max_tokens":4}')"
  if [[ "${sse}" != *"data: [DONE]"* ]]; then
    echo "FAIL: missing data: [DONE] from ${target}: ${sse}" >&2
    exit 1
  fi
  echo "  ok: ${target} streamed SSE with data: [DONE]"
done

echo "[5/6] Verifying simulated worker failure and retry failover to Worker-2..."
curl -sf -X POST "${WORKER_1_URL}/admin/fail" \
  -H "Content-Type: application/json" \
  -d '{"fail":true}' >/dev/null
w1_health_status="$(curl -s -o /dev/null -w '%{http_code}' "${WORKER_1_URL}/health")"
if [[ "${w1_health_status}" != "503" ]]; then
  echo "FAIL: expected Worker-1 /health to return 503 in fail mode, got ${w1_health_status}" >&2
  exit 1
fi
for i in 1 2 3; do
  failover_resp="$(curl -sf -X POST "${GATEWAY_1_URL}/v1/chat/completions" \
    -H "Content-Type: application/json" \
    -d "{\"model\":\"synthetic-demo-model\",\"messages\":[{\"role\":\"system\",\"content\":\"pin-${i}\"},{\"role\":\"user\",\"content\":\"failover\"}],\"stream\":false,\"max_tokens\":4}")"
  if [[ "${failover_resp}" != *"Worker-2 synthetic"* ]]; then
    echo "FAIL: expected failover response ${i} from Worker-2, got: ${failover_resp}" >&2
    exit 1
  fi
done
echo "  ok: Worker-1 returned 503 and all 3 failover completions succeeded via Worker-2"
curl -sf -X POST "${WORKER_1_URL}/admin/fail" \
  -H "Content-Type: application/json" \
  -d '{"fail":false}' >/dev/null

echo "[6/6] Verifying dynamic membership sync (add + delete Worker-3)..."
curl -sf -X PUT "${MEMBERSHIP_URL}/v1/membership/members/Worker-3" \
  "${AUTH_ARGS[@]}" \
  -H "Content-Type: application/json" \
  -d '{"url":"http://worker-2:9002","max_concurrent":32,"is_mock":false,"draining":false}' >/dev/null
wait_for_contains "${GATEWAY_1_URL}/api/v1/workers" "Worker-3" "gateway-1"
wait_for_contains "${GATEWAY_2_URL}/api/v1/workers" "Worker-3" "gateway-2"
echo "  ok: both gateways observed Worker-3"

curl -sf -X DELETE "${MEMBERSHIP_URL}/v1/membership/members/Worker-3" \
  "${AUTH_ARGS[@]}" >/dev/null
wait_for_absent "${GATEWAY_1_URL}/api/v1/workers" "Worker-3" "gateway-1"
wait_for_absent "${GATEWAY_2_URL}/api/v1/workers" "Worker-3" "gateway-2"
echo "  ok: both gateways removed Worker-3"

echo "PASS: All OmniServe-Go Docker smoke checks succeeded."
