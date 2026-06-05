#!/usr/bin/env bash
set -euo pipefail

# ── Config ────────────────────────────────────────────────────────────────────
readonly COUNT=100
readonly BASE_URL="http://localhost:8080/api/v1/payments"

# ── Header ────────────────────────────────────────────────────────────────────
echo "========================================================"
echo "  VaultStream Load Test  (${COUNT} sequential payments)"
echo "========================================================"
echo ""

SUCCESS=0      # HTTP 202
OTHER=0        # anything else
OTHER_CODES="" # space-separated list of non-202 codes seen

# ── Submit loop ───────────────────────────────────────────────────────────────
# SECONDS is a bash builtin that counts elapsed seconds since it was last set.
SECONDS=0

for i in $(seq 1 "$COUNT"); do
    # Include loop index + PID to guarantee uniqueness across concurrent runs
    idem_key="load-test-${i}-$$"

    http_code=$(curl -s -o /dev/null -w "%{http_code}" \
        --max-time 10 \
        -X POST "$BASE_URL" \
        -H "Content-Type: application/json" \
        -d "{
              \"merchantId\":     \"load-test\",
              \"amount\":         \"1.00\",
              \"currency\":       \"USD\",
              \"idempotencyKey\": \"${idem_key}\"
            }" \
    || echo "000")

    if [[ "$http_code" == "202" ]]; then
        SUCCESS=$((SUCCESS + 1))
    else
        OTHER=$((OTHER + 1))
        OTHER_CODES="${OTHER_CODES} ${http_code}"
    fi

    # Progress line every 10 requests
    if [[ $((i % 10)) -eq 0 ]]; then
        printf "    [%3d/%d]  202: %-4d  other: %d\n" \
            "$i" "$COUNT" "$SUCCESS" "$OTHER"
    fi
done

elapsed=$SECONDS
# Guard against sub-second runs to avoid division by zero
[[ $elapsed -eq 0 ]] && elapsed=1
throughput=$((COUNT / elapsed))

# ── Results ───────────────────────────────────────────────────────────────────
echo ""
echo "========================================================"
echo "  Results"
echo "========================================================"
printf "  Total payments sent:  %d\n"   "$COUNT"
printf "  HTTP 202 (accepted):  %d\n"   "$SUCCESS"
printf "  Other status codes:   %d\n"   "$OTHER"
if [[ -n "${OTHER_CODES}" ]]; then
    echo "    Codes seen:${OTHER_CODES}"
fi
echo ""
printf "  Total time:           %d s\n"              "$elapsed"
printf "  Throughput:           %d payments/s\n"     "$throughput"
echo ""
echo "  Prometheus metrics endpoint:"
echo "    http://localhost:8080/actuator/prometheus"
echo ""

# Exit non-zero if any request failed so CI pipelines can catch regressions.
if [[ $OTHER -gt 0 ]]; then
    echo "  WARNING: $OTHER payment(s) did not return HTTP 202"
    exit 1
fi
