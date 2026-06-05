#!/usr/bin/env bash
set -euo pipefail

# ── Header ────────────────────────────────────────────────────────────────────
echo "========================================================"
echo "  VaultStream Failure Injection Suite"
echo "========================================================"
echo ""

PASS=0
FAIL=0

# ── Helper functions ──────────────────────────────────────────────────────────

# Returns 0 if the api-gateway reports status=UP, non-zero otherwise.
check_health() {
    local body
    body=$(curl -sf --max-time 3 http://localhost:8080/actuator/health 2>/dev/null) || return 1
    echo "$body" | grep -q '"status":"UP"'
}

# POSTs a single payment and echoes only the HTTP status code.
# Accepts an optional idempotencyKey argument; defaults to a random value.
# Falls back to "000" on a network-level curl failure so callers always get
# a string to compare without triggering set -e.
submit_payment() {
    local key="${1:-key-${RANDOM}}"
    curl -s -o /dev/null -w "%{http_code}" \
        --max-time 10 \
        -X POST "http://localhost:8080/api/v1/payments" \
        -H "Content-Type: application/json" \
        -d "{
              \"merchantId\":  \"test-merchant\",
              \"amount\":      \"99.99\",
              \"currency\":    \"USD\",
              \"idempotencyKey\": \"${key}\"
            }" \
    || echo "000"
}

# Polls check_health up to 30 times (1 s apart).
# Prints "Gateway healthy" on success or "ERROR: gateway did not recover" and
# returns 1 on timeout.
wait_for_health() {
    local attempts=0
    until check_health 2>/dev/null; do
        attempts=$((attempts + 1))
        if [[ $attempts -ge 30 ]]; then
            echo "ERROR: gateway did not recover"
            return 1
        fi
        sleep 1
    done
    echo "Gateway healthy"
}

pass_test() { echo "  PASS: $1"; PASS=$((PASS + 1)); }
fail_test() { echo "  FAIL: $1"; FAIL=$((FAIL + 1)); }

# ── Pre-flight ────────────────────────────────────────────────────────────────
echo "Waiting for api-gateway to be healthy..."
wait_for_health
echo ""

# ── TEST 1: Baseline payment flow ─────────────────────────────────────────────
echo "TEST 1 — Baseline payment flow"
test1_ok=true
for i in 1 2 3 4 5; do
    code=$(submit_payment "baseline-${i}-$$")
    if [[ "$code" != "202" ]]; then
        echo "    Payment $i returned HTTP $code (expected 202)"
        test1_ok=false
    fi
done
if $test1_ok; then
    pass_test "baseline payment flow"
else
    fail_test "baseline payment flow"
fi

# ── TEST 2: Idempotency deduplication ─────────────────────────────────────────
echo ""
echo "TEST 2 — Idempotency deduplication"
IDEM_KEY="idempotency-fixed-key-$$"
code_first=$(submit_payment "$IDEM_KEY")
code_second=$(submit_payment "$IDEM_KEY")
echo "    First submission (unique key):  HTTP $code_first"
echo "    Second submission (same key):  HTTP $code_second"
if [[ "$code_first" == "202" && "$code_second" == "200" ]]; then
    pass_test "idempotency deduplication"
else
    echo "    Expected first=202 second=200"
    fail_test "idempotency deduplication"
fi

# ── TEST 3: Redis failure and recovery ────────────────────────────────────────
echo ""
echo "TEST 3 — Redis failure and recovery"
echo "    Stopping container: vaultstream-redis"
docker stop vaultstream-redis > /dev/null

code_redis_down=$(submit_payment "redis-down-$$")
echo "    With Redis stopped: HTTP $code_redis_down"

echo "    Starting container: vaultstream-redis"
docker start vaultstream-redis > /dev/null
sleep 3

code_redis_up=$(submit_payment "redis-up-after-$$")
echo "    After Redis recovery: HTTP $code_redis_up"

if [[ "$code_redis_down" == "202" && "$code_redis_up" == "202" ]]; then
    pass_test "Redis failure and recovery"
else
    echo "    Expected 202/202, got ${code_redis_down}/${code_redis_up}"
    fail_test "Redis failure and recovery"
fi

# ── TEST 4: Kafka stop / circuit breaker fallback ─────────────────────────────
echo ""
echo "TEST 4 — Circuit breaker fallback on Kafka failure"
echo "    Stopping container: vaultstream-kafka"
docker stop vaultstream-kafka > /dev/null

# LedgerClient cannot reach the fallback Kafka topic; the circuit breaker
# fallback path (ledgerFallback) should still return 202 to the caller.
code_kafka_down=$(submit_payment "kafka-down-$$")
echo "    With Kafka stopped: HTTP $code_kafka_down"

echo "    Starting container: vaultstream-kafka"
docker start vaultstream-kafka > /dev/null
sleep 5
echo "    Kafka restarted — circuit will reset after wait-duration-in-open-state"

if [[ "$code_kafka_down" == "202" ]]; then
    pass_test "circuit breaker fallback on Kafka failure"
else
    echo "    Expected 202, got $code_kafka_down"
    fail_test "circuit breaker fallback on Kafka failure"
fi

# ── TEST 5: Summary ───────────────────────────────────────────────────────────
echo ""
echo "========================================================"
printf "  Results: %d / %d tests passed\n" "$PASS" "$((PASS + FAIL))"
echo "========================================================"
if [[ $FAIL -eq 0 ]]; then
    echo "  All systems nominal"
else
    echo "  $FAIL test(s) failed — review the output above"
    exit 1
fi
