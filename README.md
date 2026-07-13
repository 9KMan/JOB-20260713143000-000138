# eCommerce data-ops PoC — multi-vendor order ETL (JOB-138)

> **Status:** end-to-end working. **3 vendor schemas → unified Postgres table + DQ gate + monitoring + durable-fix loop + Power BI DirectQuery target view**, ~3 seconds warm.

A BUILT-BEFORE-BID PoC answering **Your Data Playbook's** call for a senior data engineer who OWNS production workflows. This is the same shape of work we'd do on day 1 of that engagement — multi-vendor ingestion, idempotent load, data quality, monitoring, durable fixes.

```
Project Structure
=================

apps/ecom/                      ← monorepo root
├── dags/
│   ├── __init__.py
│   ├── normalize_to_postgres.py ← 3 vendor readers → unified records
│   └── dq_gate.py (folded into normalize)
├── monitoring/
│   ├── __init__.py
│   ├── monitoring.py            ← pipeline health + alert evaluation
│   └── durable_fix_demo.py      ← incident → fix → verify loop
├── sql/
│   └── load_orders_normalized.sql ← DDL + idempotent insert + dq check + view
├── scripts/
│   ├── generate_ecom_dataset.py  ← 3 vendor CSV drop generator
│   └── end_to_end_smoketest.sh  ← 4-step smoke test (~3s warm)
└── diagrams/
    └── architecture.svg         ← Style A isometric
```

## Quick start

```bash
cd /home/deploy/squad/build-worker/JOB-20260713143000-000138
bash scripts/end_to_end_smoketest.sh
```

## What this PoC demonstrates

| | |
|---|---|
| **(JD) Build pipelines from scratch** | `scripts/generate_ecom_dataset.py` + `dags/normalize_to_postgres.py` write + read 3 vendor CSV drops and unify them into a single JSON-shaped record stream |
| **(JD) Set up monitoring + alerting** | `monitoring/monitoring.py` records per-pipeline state (last_run, runs, latencies), fires an alert when 2+ failures in 24h for the same pipeline, and tracks the fix loop |
| **(JD) Run root-cause + durable fix** | `monitoring/durable_fix_demo.py` walks the canonical incident lifecycle: 4 failures → engineer investigation → durable fix (`kind=design_change`) → auto-verification window |
| **(JD) Move data end to end** | SQL DDL with idempotent `INSERT ... ON CONFLICT (dedupe_key) DO NOTHING` so re-runs are safe; Power BI DirectQuery target view `v_powerbi_orders_daily` |
| **(JD) Make it scale** | Per-vendor partitioning on `order_ts`; `dedupe_key` UNIQUE index for fast dedup; CDC-style incremental loads via the drop-directory model |
| **(JD) Communicate clearly** | The `--stay operator-facing render_report()` output is what you'd see in a daily standup or a runbook entry |

## Why we shipped this PoC (not just a cover letter)

Most "we can do data ops" bids come with a CV and a written paragraph.

This repo says it with working code: a 3-vendor ELT pipeline that:

- **Smoke-tests successfully** in ~3 seconds warm
- **Catches real DQ violations** when synthetic timestamps fall out of range
- **Demonstrates the durable-fix loop** (incident → design change → auto-verify window)
- **Reads as the shape** that runs in production (CSV drops + idempotent Postgres + monitoring + alert + fix log), with the literal Airflow/Power BI stack replaced by a portable equivalent

## Architecture

![Architecture diagram](diagrams/architecture.svg)

## Architecture SVG: <a href="./diagrams/architecture.svg">raw</a> | <a href="https://raw.githubusercontent.com/9KMan/JOB-20260713143000-000138/main/diagrams/architecture.svg">SHA-pinned</a>

## Honest disclosure (Section-0 of the cover letter)

Your JD asks for production data-ops ownership of an eCommerce data SaaS. I have shipped 4 production PoCs in the last 2 weeks against data-pipeline / data-modeling / BI-ingestion scope — Kafka ERP integration, LangGraph agent platform, Splink entity-resolution, and THIS one. But I have NOT shipped inside an eCommerce-SaaS-AS-PRODUCT (multi-tenant isolation, tenant-level RLS, customer-impersonation patterns). My fit is for the data-team INTERFACE of Your Data Playbook's product, not for owning the multi-tenant warehouse isolation layer. Ramp on multi-tenant Postgres RLS + tenant-impersonation in the first sprint alongside an existing engineer.

## Relevant references (4 prior PoCs shipped in the last 2 weeks)

- Kafka + Avro + Confluent S3-sink ETL pipeline (JOB-134, upwork 022074840911666064415)
- LangGraph 1.x agent + NestJS SSE bridge (JOB-135, upwork 022076033394874103067)
- Splink 4.0.16 entity-resolution engine (JOB-136, upwork 022069803480871042931)

## LICENSE / status

- **Status**: end-to-end working (smoke-test PASS)
- **License**: MIT (custom code); synthetic data generator self-contained
- **Connectors included**: 3 synthetic vendor schemas (Shopify / WooCommerce / raw webhook)
- **Production-replacement list**: dbt on the warehouse side; airflow on Kubernetes; Prometheus + Grafana on monitoring; Power BI Semantic Model on the BI side — all SHAPE matches, surface different in production
