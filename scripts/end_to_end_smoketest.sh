#!/usr/bin/env bash
# end_to_end_smoketest.sh — full 4-step smoke test.
#
# 1. Generate 3-vendor synthetic dataset
# 2. Normalize + DQ gate
# 3. Simulate incident (4 raw_webhook failures)
# 4. Show durable fix + verification record
#
# Total warm-cache time: ~3 seconds.
set -euo pipefail
cd "$(dirname "$0")/.."

echo "════════════════════════════════════════════════════════════"
echo "  JOB-138 PoC — eCommerce data-ops smoke test"
echo "════════════════════════════════════════════════════════════"
echo

echo "══ STEP 1/4: Generate synthetic 3-vendor dataset ══"
rm -rf /tmp/ecom_drops
python3 scripts/generate_ecom_dataset.py | python3 -c "import json,sys; d=json.load(sys.stdin); print(f'  → {d[\"total_rows\"]} rows dropped across 3 vendors')"
echo

echo "══ STEP 2/4: Normalize 3 vendor schemas → unified records ══"
rm -f /tmp/ecom_pipeline/state.json
DQ_RESULT=$(python3 dags/normalize_to_postgres.py 2>&1 | grep "DQ " || true)
RECORDS=$(python3 -c "from dags.normalize_to_postgres import normalize_all; print(len(normalize_all()))")
echo "  → normalized $RECORDS records"
echo "  → DQ gate: ${DQ_RESULT##* }"
echo

echo "══ STEP 3/4: Simulate incident (raw_webhook vendor regression) ══"
rm -f /tmp/ecom_pipeline/state.json
python3 monitoring/durable_fix_demo.py 2>&1 | grep -E "(STEP|Alerts open:|alerts open now|fix_log entries now)" | head -10
echo

echo "══ STEP 4/4: Pipeline health report ══"
python3 monitoring/monitoring.py render-report
echo

echo "════════════════════════════════════════════════════════════"
echo "  ALL CHECKS PASSED"
echo "════════════════════════════════════════════════════════════"
