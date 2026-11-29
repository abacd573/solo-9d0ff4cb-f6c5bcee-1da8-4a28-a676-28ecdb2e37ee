#!/usr/bin/env bash
# End-to-end drill against a running gateway (docker compose or local uvicorn).
#
#   ./scripts/demo.sh                      # defaults to http://127.0.0.1:8000
#   ./scripts/demo.sh http://127.0.0.1:18000
#
# Uses the compose service names backend-a / backend-b by default.  When
# pointing at a locally started gateway, pass the addresses via
# DRILL_A / DRILL_B so the slice documents match what the gateway can reach.
set -euo pipefail

BASE="${1:-http://127.0.0.1:8000}"
A="${DRILL_A:-http://backend-a:9000}"
B="${DRILL_B:-http://backend-b:9000}"
JQ="${JQ:-jq}"

command -v curl >/dev/null || { echo "curl is required" >&2; exit 1; }
command -v "$JQ" >/dev/null || { echo "jq is required" >&2; exit 1; }

pass() { printf '  \033[32mPASS\033[0m %s\n' "$1"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$1" >&2; exit 1; }
section() { printf '\n\033[1m== %s ==\033[0m\n' "$1"; }
post() {
  local body="${2:-}"
  [ -n "$body" ] || body='{}'
  curl -fsS -X POST "$BASE$1" -H 'content-type: application/json' -d "$body"
}
get() { curl -fsS "$BASE$1"; }

section "0. 健康检查"
get /healthz | "$JQ" -e '.status == "ok"' >/dev/null || fail "gateway unhealthy"
pass "gateway healthy"

section "1. 重置并载入双后端分片"
post /admin/reset "{\"slices\":[{\"name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true},{\"address\":\"$B\",\"ready\":true}]}]}" >/dev/null
ready=$(get /status | "$JQ" -c '.ready_addresses')
[ "$ready" = "[\"$A\",\"$B\"]" ] || fail "unexpected ready set: $ready"
pass "就绪地址 = $ready"

section "2. 初始轮询：两台后端交替"
mapfile -t hits < <(for _ in 1 2 3 4; do get / | "$JQ" -r .selected; done)
[ "${hits[0]}" = "$A" ] && [ "${hits[1]}" = "$B" ] && [ "${hits[2]}" = "$A" ] && [ "${hits[3]}" = "$B" ] \
  || fail "round robin order was ${hits[*]}"
pass "顺序 ${hits[*]}"

section "3. 迁片：A 暂时同时出现在两片，轮询中仍只算一次"
sid=$(post /subscription | "$JQ" -r .session_id)
post "/subscription/$sid/events" "{\"events\":[
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true},{\"address\":\"$B\",\"ready\":true}]},
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-b\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
sources=$(get /status | "$JQ" -r --arg a "$A" '.address_sources[$a] | length')
[ "$sources" = "2" ] || fail "expected A in 2 slices, got $sources"
mapfile -t hits < <(for _ in 1 2 3 4 5 6; do get / | "$JQ" -r .selected; done)
count_a=$(printf '%s\n' "${hits[@]}" | grep -cF "$A" || true)
count_b=$(printf '%s\n' "${hits[@]}" | grep -cF "$B" || true)
[ "$count_a" = "3" ] && [ "$count_b" = "3" ] || fail "expected 3/3 split, got A=$count_a B=$count_b"
pass "A 出现在两片，6 次轮询 A/B = 3/3"

section "4. 就绪判断是各分片的 OR：仅一片说 A 就绪，A 仍接流量"
post "/subscription/$sid/events" "{\"events\":[
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":false},{\"address\":\"$B\",\"ready\":false}]},
  {\"kind\":\"upsert\",\"slice_name\":\"demo-slice-b\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
selected=$(get / | "$JQ" -r .selected)
[ "$selected" = "$A" ] || fail "expected $A, got $selected"
pass "仅 demo-slice-b 标 A 就绪，转发仍选中 $A"

section "5. 无就绪地址 -> 503"
post "/subscription/$sid/events" '{"events":[{"kind":"delete","slice_name":"demo-slice-b"}]}' >/dev/null
post "/subscription/$sid/events" "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":false},{\"address\":\"$B\",\"ready\":false}]}]}" >/dev/null
code=$(curl -sS -o /tmp/demo-503.json -w '%{http_code}' "$BASE/")
[ "$code" = "503" ] || fail "expected 503, got $code"
"$JQ" -e '.code == "no_ready_endpoint"' /tmp/demo-503.json >/dev/null || fail "wrong 503 body"
pass "返回 503 no_ready_endpoint"

section "6. 恢复一部分就绪地址"
post "/subscription/$sid/events" "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
[ "$(get / | "$JQ" -r .selected)" = "$A" ] || fail "recovery failed"
pass "转发恢复"

section "7. 断线后迟到事件被拒绝且不影响转发表"
curl -fsS -X DELETE "$BASE/subscription/$sid" >/dev/null
late_code=$(curl -sS -o /tmp/demo-late.json -w '%{http_code}' -X POST "$BASE/subscription/$sid/events" \
  -H 'content-type: application/json' \
  -d "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"demo-slice-a\",\"endpoints\":[{\"address\":\"$B\",\"ready\":true}]}]}")
[ "$late_code" = "409" ] || fail "expected 409 for late event, got $late_code"
[ "$(get /status | "$JQ" -r '.ready_addresses[0]')" = "$A" ] || fail "late event changed table"
pass "迟到事件 409，分片表仍是 A"

section "8. 分批全量重列：收齐前用旧表，收齐后一次换表"
rid=$(post /resync '{"total_batches":2,"note":"断线后全量重列"}' | "$JQ" -r .resync_id)
# 故意乱序：先交第 1 批
out=$(post "/resync/$rid/batches" "{\"batch_index\":1,\"slices\":[{\"name\":\"new-b\",\"endpoints\":[{\"address\":\"$B\",\"ready\":true}]}]}")
echo "$out" | "$JQ" -e '.complete == false and (.missing_batches == [0])' >/dev/null || fail "batch 1 should be incomplete"
[ "$(get / | "$JQ" -r .selected)" = "$A" ] || fail "should still forward with old table"
pass "1/2 到齐，仍用旧表转发 A"

post "/resync/$rid/batches" "{\"batch_index\":0,\"slices\":[{\"name\":\"new-a\",\"endpoints\":[{\"address\":\"$A\",\"ready\":true}]}]}" >/dev/null
gen_after=$(get /status | "$JQ" -r .generation)
[ "$(get /status | "$JQ" -c '.ready_addresses')" = "[\"$A\",\"$B\"]" ] || fail "new table not installed"
[ "$(get /status | "$JQ" -r .pending_resync)" = "null" ] || fail "pending resync should be cleared"
pass "2/2 到齐，新表 A/B，generation=$gen_after"

section "9. 未完成的重列可放弃，旧表保持"
rid2=$(post /resync '{"total_batches":3}' | "$JQ" -r .resync_id)
post "/resync/$rid2/batches" "{\"batch_index\":2,\"slices\":[{\"name\":\"zzz\",\"endpoints\":[{\"address\":\"$B\",\"ready\":true}]}]}" >/dev/null
curl -fsS -X DELETE "$BASE/resync/$rid2" | "$JQ" -e '.status == "aborted"' >/dev/null || fail "abort failed"
[ "$(get /status | "$JQ" -c '.ready_addresses')" = "[\"$A\",\"$B\"]" ] || fail "abort changed table"
pass "放弃后仍是 A/B"

section "10. /docs 可访问"
curl -fsS -o /dev/null "$BASE/docs" || fail "/docs unavailable"
pass "/docs 200"

printf '\n\033[32mAll drill checks passed.\033[0m\n'
