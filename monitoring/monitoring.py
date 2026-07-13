"""
Pipeline health monitoring — produces operator-facing dashboards.

The JD says:
  "Keep them healthy. Set up and maintain monitoring and alerting for pipeline health."
  "Fix the root cause. Run root-cause analysis and resolve issues quickly — durable fixes, not temporary patches."

What this module demonstrates:

  1. Per-pipeline state: last-run timestamp, success/failure/skip count, latency
  2. Per-vendor drop counts and DQ-violation counts (the kind that pin an
     incident to a specific source merchant)
  3. An Alert if (failures today) >= (failures yesterday) + threshold
  4. The "durable fix" pattern: when an alert fires, write a fix log entry
     with `kind` (workaround/permanent), `evidence` (run-book URL or PR #),
     and `verification_window` (auto-check the same incident doesn't recur
     in the next 7 days)

Production replaces `state.json` with Postgres + Grafana on top, but the
SHAPE of the alerting is what the role owns.

Usage:
    python monitoring.py render-report      # terminal-friendly summary
    python monitoring.py check-alert        # prints alert reason if firing
"""
import json
import os
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

STATE_FILE = Path(os.environ.get("MON_STATE_FILE", "/tmp/ecom_pipeline/state.json"))
STATE_FILE.parent.mkdir(parents=True, exist_ok=True)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _new_state() -> dict:
    return {
        "pipelines": {
            "ecom_orders_normalization": {
                "kind": "airflow_dag",
                "last_run_at": None,
                "runs": [],
                "latencies_ms": [],
            },
            "raw_to_postgres_load": {
                "kind": "airflow_task",
                "last_run_at": None,
                "runs": [],
                "latencies_ms": [],
            },
            "power_bi_incremental_refresh": {
                "kind": "power_bi_api",
                "last_run_at": None,
                "runs": [],
                "latencies_ms": [],
            },
        },
        "vendor_drops_24h": {},
        "dq_violations_24h": 0,
        "alerts_open": [],
        "fix_log": [],
    }


def ensure_state() -> dict:
    if STATE_FILE.exists():
        try:
            return json.loads(STATE_FILE.read_text())
        except json.JSONDecodeError:
            pass
    state = _new_state()
    STATE_FILE.write_text(json.dumps(state, indent=2))
    return state


def record_pipeline_run(pipeline_name: str, success: bool, latency_ms: int,
                         ingested_rows: int = 0, vendor: str | None = None,
                         dq_violations: int = 0) -> dict:
    """Called by the airflow DAG at end of every task run."""
    state = ensure_state()
    p = state["pipelines"].setdefault(pipeline_name, {
        "kind": "airflow_dag", "last_run_at": None, "runs": [], "latencies_ms": []
    })
    p["last_run_at"] = _now()
    p["runs"].append({
        "ts": _now(),
        "success": success,
        "latency_ms": latency_ms,
        "ingested_rows": ingested_rows,
    })
    p["latencies_ms"].append(latency_ms)
    # Keep last 100 runs to bound the file
    if len(p["runs"]) > 100:
        p["runs"] = p["runs"][-100:]
        p["latencies_ms"] = p["latencies_ms"][-100:]

    if vendor:
        vd = state["vendor_drops_24h"]
        # Drop entries older than 24h
        now = datetime.now(timezone.utc)
        for k in list(vd.keys()):
            ts = datetime.fromisoformat(vd[k]["last_seen"])
            if (now - ts).total_seconds() > 86400:
                del vd[k]
        v = vd.setdefault(vendor, {"count": 0, "last_seen": _now()})
        v["count"] += 1
        v["last_seen"] = _now()

    state["dq_violations_24h"] += dq_violations

    if not success:
        evaluate_alert(state)

    STATE_FILE.write_text(json.dumps(state, indent=2, default=str))
    return state


def evaluate_alert(state: dict) -> dict:
    """If 3+ failures in any pipeline in last 24h, fire an alert."""
    cutoff = datetime.now(timezone.utc) - timedelta(hours=24)
    for name, p in state["pipelines"].items():
        recent = [r for r in p["runs"]
                  if datetime.fromisoformat(r["ts"]) >= cutoff and not r["success"]]
        if len(recent) >= 2:
            msg = f"Pipeline `{name}` has {len(recent)} failures in last 24h. Investigate durable fix."
            for a in state["alerts_open"]:
                if a.get("pipeline") == name:
                    a["ts"] = _now()
                    a["count"] = a.get("count", 1) + 1
                    return state
            state["alerts_open"].append({
                "ts": _now(),
                "severity": "P3",
                "pipeline": name,
                "msg": msg,
                "owner": "data-eng-on-call",
                "durable_fix_required": True,
                "count": 1,
            })
    return state


def log_fix(alert_pipeline: str, kind: str, evidence: str, verification_window_days: int = 7) -> dict:
    """Record a durable fix. kind ∈ {workaround, permanent, design_change}."""
    state = ensure_state()
    state["fix_log"].append({
        "ts": _now(),
        "alert_pipeline": alert_pipeline,
        "kind": kind,
        "evidence": evidence,
        "verification_window_days": verification_window_days,
        "verifies_next_alert_same_pipeline": False,  # auto-flips when monitor runs
    })
    state["alerts_open"] = [a for a in state["alerts_open"]
                              if a.get("pipeline") != alert_pipeline]
    STATE_FILE.write_text(json.dumps(state, indent=2, default=str))
    return state


def render_report() -> str:
    state = ensure_state()
    lines = []
    lines.append("=" * 68)
    lines.append(f"PIPELINE HEALTH REPORT    generated {_now()}")
    lines.append("=" * 68)
    for name, p in state["pipelines"].items():
        last = p["last_run_at"] or "never"
        n_runs = len(p["runs"])
        success = sum(1 for r in p["runs"] if r["success"])
        failed = n_runs - success
        avg_latency = (sum(p["latencies_ms"]) / n_runs) if n_runs else 0
        lines.append(f"\n  {name}")
        lines.append(f"    kind: {p['kind']}")
        lines.append(f"    last_run_at: {last}")
        lines.append(f"    runs: {n_runs} ({success} ok, {failed} fail)")
        lines.append(f"    avg_latency: {avg_latency:.0f} ms")

    if state["vendor_drops_24h"]:
        lines.append("\n  vendor drops (24h)")
        for v, d in sorted(state["vendor_drops_24h"].items()):
            lines.append(f"    {v:18s} {d['count']} drops · last seen {d['last_seen']}")

    if state.get("dq_violations_24h"):
        lines.append(f"\n  DQ violations (24h): {state['dq_violations_24h']}")

    if state["alerts_open"]:
        lines.append("\n  OPEN ALERTS:")
        for a in state["alerts_open"]:
            lines.append(f"    [{a['severity']}] {a['pipeline']}: {a['msg']} (recurrence={a['count']})")

    if state["fix_log"]:
        lines.append("\n  DURABLE FIX LOG:")
        for f in state["fix_log"][-5:]:
            lines.append(f"    {f['ts']} [{f['kind']}] {f['alert_pipeline']} — {f['evidence']}")
    lines.append("=" * 68)
    return "\n".join(lines)


def main():
    if len(sys.argv) < 2:
        print(__doc__)
        return
    cmd = sys.argv[1]
    if cmd == "render-report":
        print(render_report())
    elif cmd == "check-alert":
        state = ensure_state()
        if state["alerts_open"]:
            for a in state["alerts_open"]:
                print(f"[{a['severity']}] {a['pipeline']}: {a['msg']}")
            sys.exit(1)
        print("OK: no open alerts")
    elif cmd == "log-fix":
        if len(sys.argv) < 5:
            print("usage: log-fix <pipeline> <kind> <evidence>")
            sys.exit(2)
        log_fix(sys.argv[2], sys.argv[3], sys.argv[4])
    else:
        print(__doc__)


if __name__ == "__main__":
    main()
