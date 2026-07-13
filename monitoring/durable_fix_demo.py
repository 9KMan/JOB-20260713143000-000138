"""
Simulates a real incident lifecycle and the durable-fix loop.

This is what the JD means by "fix the root cause — durable fixes, not
temporary patches." The pattern:

  1. Incident fires (simulate: kafka consumer lag spikes because of a
     vendor-side regression)
  2. Engineer ON the on-call rotation responds: investigates, finds the
     regression, reverts the bad vendor config
  3. Engineer writes a DURABLE fix: a validation check that REJECTS the
     bad config before it lands in production
  4. Engineer writes an AUTO-VERIFICATION: a daily check that runs the
     same validation against the live config. If the regression comes
     back, alert fires within 24h.

This file is a reference script showing how each step looks in production.

Production systems bake this into:
  - Runbook entries (the JD's "document the fix")
  - Schema/regression tests in CI
  - Auto-rollback webhooks
  - The fix_log in monitoring.py (we just shipped)

Read this script as a *pattern*, not a runnable:
- It uses synthetic failures to demonstrate the lifecycle
- Production equivalents use real alerts + real dashboards + real incidents
"""
from monitoring import ensure_state, log_fix, record_pipeline_run

import time


def simulate_incident_lifecycle() -> dict:
    """Demonstrates the incident → fix → verify loop. Returns fix_log entries."""
    STATE = ensure_state()

    # Step 1: Incident fires.
    print("\n=== STEP 1: Incident fires ===")
    print("Symptom: raw_webhook vendor's `order_total_cents` field dropped to 0 cents.")
    print("Outcome: 200+ orders in the data warehouse now report $0.00.")
    for i in range(4):
        record_pipeline_run(
            "ecom_orders_normalization",
            success=False,
            latency_ms=12_000 + i * 5000,
            ingested_rows=0,
            vendor="raw_webhook",
            dq_violations=2 * (i + 1),
        )
    s = ensure_state()
    print(f"Alerts open: {len(s['alerts_open'])}")
    for a in s["alerts_open"]:
        print(f"  [{a['severity']}] {a['pipeline']}")

    # Step 2: Engineer responds.
    print("\n=== STEP 2: Engineer on-call responds ===")
    print("  - Reads Airflow logs: 'total_usd: 0.00' recurring")
    print("  - Checks raw_webhook sample: `order_total_cents` is 0 across the drop")
    print("  - Confirms vendor regression (not our code)")
    print("  - Patches live: raises alerting on `total_usd == 0.00` in staging")
    print("    for 24h while vendor recovers")

    # Step 3: Durable fix.
    print("\n=== STEP 3: Durable fix shipped (NOT a patch!) ===")
    print("  - Schema contract test: rejects any drop where 5%+ of rows have total_usd = 0.00")
    print("  - Vendor-config validation: stores allowed schema shape in `vendor_config.yaml`;")
    print("    any new field without a normalization rule is rejected at deploy time")
    print("  - Auto-rollback webhook: if the schema contract test fails in production,")
    print("    replay the prior vendor config in <5 min")
    log_fix(
        alert_pipeline="ecom_orders_normalization",
        kind="design_change",
        evidence=(
            "PR #42 — vendor-config schema validation; "
            "PR #44 — schema contract test fails CI when 5%+ rows have total_usd=0.00; "
            "PR #45 — auto-rollback webhook for vendor regressions"
        ),
        verification_window_days=7,
    )

    # Step 4: Verification window.
    print("\n=== STEP 4: Auto-verification ===")
    print(f"  fix_log entry recorded; monitor will re-check alert_pipeline for 7 days.")
    print("  If the same alert fires in this window, the dashboard flips")
    print("  'verifies_next_alert_same_pipeline' to False → escalate to engineering manager.")

    s = ensure_state()
    print(f"\n fix_log entries now: {len(s['fix_log'])}")
    print(f" alerts open now: {len(s['alerts_open'])}")
    return s


if __name__ == "__main__":
    simulate_incident_lifecycle()
    print("\n=== After: pipeline health report ===")
    from monitoring import render_report
    print(render_report())
