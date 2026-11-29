#!/usr/bin/env bash
# Cross-zone failover drill against a running gateway.
#
#   ./scripts/failover-demo.sh                       # http://127.0.0.1:8000
#   DRILL_A=http://127.0.0.1:19001 DRILL_B=http://127.0.0.1:19002 \
#     ./scripts/failover-demo.sh http://127.0.0.1:18000
#
# Prerequisites: the gateway knows the two zone backends via
# DRILL_ZONE_A_ADDRESS / DRILL_ZONE_B_ADDRESS and each has 2 drill slots.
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
dr() { curl -fsS "$BASE/failover?source_zone=$1"; }
# Slow variant so the caller controls how long the slot stays occupied.
drslow() { curl -fsS "$BASE/failover?source_zone=$1&delay=${2:-3}"; }
table() {
  post /admin/reset "{\"slices\":[{\"name\":\"zone-slice\",\"endpoints\":[
    {\"address\":\"$A\",\"ready\":$1},
    {\"address\":\"$B\",\"ready\":$2}]}]}" >/dev/null
}
# Flip readiness through an incremental slice event: unlike /admin/reset this
# does not touch in-flight leases, matching how a real EndpointSlice update
# removes a backend and later adds it back.
set_ready() {
  local sid
  sid=$(get /status | "$JQ" -r '.active_subscription.session_id // empty')
  if [ -z "$sid" ]; then
    sid=$(post /subscription | "$JQ" -r '.session_id')
  fi
  post "/subscription/$sid/events" "{\"events\":[{\"kind\":\"upsert\",\"slice_name\":\"zone-slice\",\"endpoints\":[
    {\"address\":\"$A\",\"ready\":$1},
    {\"address\":\"$B\",\"ready\":$2}]}]}" >/dev/null
}
free_slots() { get /status | "$JQ" -r --arg z "$1" '.failover.zones[$z].free_slots'; }
in_flight() { get /status | "$JQ" -r --arg z "$1" '.failover.zones[$z].in_flight'; }

section "0. 健康检查"
get /healthz | "$JQ" -e '.status == "ok"' >/dev/null || fail "gateway unhealthy"
get /status | "$JQ" -e '.failover.capacity_per_zone == 2' >/dev/null || fail "capacity != 2"
pass "gateway healthy，每区 2 个名额"

section "1. 本区就绪且有空位：请求留在本区"
table true true
dr a | "$JQ" -e '.selected == $A and .borrowed == false and .target_zone == "a"' --arg A "$A" >/dev/null \
  || fail "zone-a request did not stay local"
dr b | "$JQ" -e '.selected == $B and .borrowed == false' --arg B "$B" >/dev/null \
  || fail "zone-b request did not stay local"
[ "$(in_flight a)" = "0" ] && [ "$(in_flight b)" = "0" ] || fail "slots not released after answer"
pass "A->A、B->B，应答后名额全部释放"

section "2. A 区不可接请求：A 的请求借 B 的空位"
table false true
body=$(dr a)
echo "$body" | "$JQ" -e '.selected == $B and .borrowed == true and .target_zone == "b"' --arg B "$B" >/dev/null \
  || fail "expected borrow on B, got $body"
# B 自己的请求仍然能接到（借位不会把 B 的名额吃光）。
dr b | "$JQ" -e '.selected == $B and .borrowed == false' --arg B "$B" >/dev/null || fail "B's own traffic blocked"
pass "A 宕时 A->B 借位成功，B 自身请求仍由 B 处理"

section "3. 两区都不可用：直接 503，不转发"
table false false
code=$(curl -sS -o /tmp/dr-503.json -w '%{http_code}' "$BASE/failover?source_zone=a")
[ "$code" = "503" ] || fail "expected 503, got $code"
"$JQ" -e '.code == "no_slot_available"' /tmp/dr-503.json >/dev/null || fail "wrong 503 body"
[ "$(in_flight a)" = "0" ] && [ "$(in_flight b)" = "0" ] || fail "503 must not occupy any slot"
pass "返回 503 no_slot_available，且未占用任何名额"

section "4. 并发借位：B 同一时刻只外借一个名额，始终给 B 自己留一个"
table false true
# 三个慢请求并发打到 /failover?source_zone=a，各占住名额直到后端应答。
( curl -sS -o /tmp/dr-c1.json -w '%{http_code}' "$BASE/failover?source_zone=a&delay=3" >/tmp/dr-c1.code ) &
p1=$!
( curl -sS -o /tmp/dr-c2.json -w '%{http_code}' "$BASE/failover?source_zone=a&delay=3" >/tmp/dr-c2.code ) &
p2=$!
( curl -sS -o /tmp/dr-c3.json -w '%{http_code}' "$BASE/failover?source_zone=a&delay=3" >/tmp/dr-c3.code ) &
p3=$!
# 等第一个借位生效（B 上出现 1 个在途），再观察竞争窗口。
for _ in $(seq 1 50); do
  [ "$(in_flight b)" = "1" ] && break
  sleep 0.1
done
[ "$(in_flight b)" = "1" ] || fail "first borrow never landed"
[ "$(free_slots b)" = "1" ] || fail "peer must keep one free slot while lending"
# 竞争窗口里同步再来的 A 请求必须立刻 503。
ccode=$(curl -sS -o /tmp/dr-c4.json -w '%{http_code}' "$BASE/failover?source_zone=a")
[ "$ccode" = "503" ] || fail "concurrent borrow exceeded the lending limit: $ccode"
"$JQ" -e '.code == "no_slot_available"' /tmp/dr-c4.json >/dev/null || fail "wrong rejection body"
# B 自己的请求仍可拿到保留的最后一个名额（慢应答，避免与上面的请求抢释放时机）。
bcode=$(curl -sS -o /tmp/dr-c5.json -w '%{http_code}' "$BASE/failover?source_zone=b&delay=3")
[ "$bcode" = "200" ] || fail "peer's own request should use the reserved slot: $bcode"
"$JQ" -e '.borrowed == false and .target_zone == "b"' /tmp/dr-c5.json >/dev/null || fail "B traffic misrouted"
wait "$p1" "$p2" "$p3"
# 三个并发 A 请求：恰好一个 200 借位成功，另外两个 503（不会排队、不会多占）。
ok=0; rejected=0
for n in 1 2 3; do
  case "$(cat /tmp/dr-c$n.code)" in
    200)
      ok=$((ok + 1))
      "$JQ" -e '.borrowed == true and .selected == $B' --arg B "$B" /tmp/dr-c$n.json >/dev/null \
        || fail "200 response $n was not a B borrow"
      ;;
    503)
      rejected=$((rejected + 1))
      "$JQ" -e '.code == "no_slot_available"' /tmp/dr-c$n.json >/dev/null \
        || fail "503 response $n had wrong body"
      ;;
    *) fail "unexpected status $(cat /tmp/dr-c$n.code) on response $n" ;;
  esac
done
[ "$ok" = "1" ] && [ "$rejected" = "2" ] || fail "expected 1 borrow + 2 rejections, got ok=$ok rejected=$rejected"
[ "$(in_flight b)" = "0" ] || fail "slots leaked after concurrent run"
# 名额释放后，新的 A 请求又能借位。
dr a | "$JQ" -e '.borrowed == true and .selected == $B' --arg B "$B" >/dev/null || fail "re-borrow after release failed"
pass "并发冲击下同一时刻最多外借 1 个名额，竞争请求 503，B 自留名额可用，释放后可再借"

section "5. 后端从就绪表移除又加回：在途请求始终占原后端名额"
table true true
curl -sS "$BASE/failover?source_zone=a&delay=3" >/tmp/dr-hold.json &
hp=$!
for _ in $(seq 1 50); do
  [ "$(in_flight a)" = "1" ] && break
  sleep 0.1
done
[ "$(in_flight a)" = "1" ] || fail "request never occupied A's slot"
# A 被移出就绪表：在途名额不释放。
set_ready false true
[ "$(in_flight a)" = "1" ] || fail "slot released when backend left the ready table"
[ "$(free_slots a)" = "1" ] || fail "held slot should reduce A's free count"
# A 重新加回：名额仍被同一请求占着。
set_ready true true
[ "$(in_flight a)" = "1" ] || fail "slot did not survive the backend re-joining"
wait "$hp"
"$JQ" -e '.selected == $A and .borrowed == false' --arg A "$A" /tmp/dr-hold.json >/dev/null \
  || fail "held request did not complete on A"
[ "$(in_flight a)" = "0" ] || fail "slot not released after backend answered"
pass "移除/加回期间名额保持，应答后才释放"

section "6. 后端恢复：A 恢复就绪后 A 的请求回到本区"
table false true
dr a | "$JQ" -e '.borrowed == true' >/dev/null || fail "pre-recovery borrow failed"
table true true
dr a | "$JQ" -e '.selected == $A and .borrowed == false' --arg A "$A" >/dev/null || fail "traffic did not return to A"
pass "A 恢复后请求回到 A，不再借位"

section "7. 非法来源区"
code=$(curl -sS -o /dev/null -w '%{http_code}' "$BASE/failover?source_zone=c")
[ "$code" = "422" ] || fail "expected 422 for source_zone=c, got $code"
pass "source_zone=c 返回 422"

printf '\n\033[32mAll failover checks passed.\033[0m\n'
