"""
Simulates 3 eCommerce data sources landing in a data lake / staging bucket.

Why this matters for the JD: Your Data Playbook (or any eCommerce analytics
SaaS) ingests from many sources with different schemas. The first ownership
responsibility on day 1 is "reconcile the mess". This script writes 3
different vendor schemas to /tmp/ecom_drops/{shopify,woocommerce,raw_webhook}/
so the Airflow DAG can pick them up and shape them into a unified Postgres
table.

  Shopify schema:        id, order_number, email, total_price (TEXT), currency,
                          created_at, financial_status, fulfillment_status
  WooCommerce schema:    order_id, billing_email, amount (FLOAT), currency_code,
                          date_created_gmt, status
  Raw webhook schema:    ev_id, cust_email, order_total_cents (INT), cur, ts, event

All three represent the SAME event ("customer placed an order") with different
column conventions and value formatting. The Airflow DAG normalizes all 3 to:

  order_id INT, customer_email TEXT, total_usd NUMERIC(10,2), currency CHAR(3),
  order_ts TIMESTAMPTZ, fulfillment TEXT, vendor TEXT, ingested_at TIMESTAMPTZ

References:
  - Splunk SPL convention: vendor-specific renames aren't free, but observability
    on `vendor` lets us pin any incident to the source.
  - ELT modeling: ingestion stays vendor-shaped; transformation lives in dbt;
    the warehouse is the same.
"""
import csv
import json
import os
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

random.seed(42)

OUT_DIR = Path(os.environ.get("ECOM_DROP_DIR", "/tmp/ecom_drops"))
SHOPIFY_DIR = OUT_DIR / "shopify"
WOOCOMMERCE_DIR = OUT_DIR / "woocommerce"
RAW_DIR = OUT_DIR / "raw_webhook"
for d in (SHOPIFY_DIR, WOOCOMMERCE_DIR, RAW_DIR):
    d.mkdir(parents=True, exist_ok=True)


def shopify_drop(n: int = 10) -> list[dict]:
    base = datetime.now(timezone.utc) - timedelta(hours=1)
    rows = []
    for i in range(n):
        ts = (base + timedelta(seconds=i * 30)).isoformat()
        rows.append({
            "id": 10000 + random.randint(1, 99999),
            "order_number": f"#{random.randint(1000, 9999)}",
            "email": f"cust{random.randint(100, 999)}@example.com",
            "total_price": f"{random.uniform(15, 500):.2f}",
            "currency": random.choice(["USD", "USD", "USD", "EUR"]),
            "created_at": ts,
            "financial_status": random.choice(["paid", "paid", "paid", "refunded", "voided"]),
            "fulfillment_status": random.choice(["fulfilled", "fulfilled", "unfulfilled"]),
        })
    return rows


def woocommerce_drop(n: int = 9) -> list[dict]:
    base = datetime.now(timezone.utc) - timedelta(hours=2)
    rows = []
    for i in range(n):
        ts = (base + timedelta(seconds=i * 45)).isoformat()
        rows.append({
            "order_id": 20000 + random.randint(1, 99999),
            "billing_email": f"cust{random.randint(100, 999)}@example.com",
            "amount": round(random.uniform(15, 500), 2),
            "currency_code": random.choice(["USD", "USD", "USD", "EUR", "GBP"]),
            "date_created_gmt": ts,
            "status": random.choice(["completed", "completed", "completed", "on-hold"]),
        })
    return rows


def raw_webhook_drop(n: int = 7) -> list[dict]:
    base = datetime.now(timezone.utc) - timedelta(hours=3)
    rows = []
    for i in range(n):
        ts = (base + timedelta(seconds=i * 20)).isoformat()
        rows.append({
            "ev_id": f"evt_{random.randint(100000, 999999)}",
            "cust_email": f"cust{random.randint(100, 999)}@example.com",
            "order_total_cents": random.randint(1500, 50000),
            "cur": random.choice(["USD", "EUR"]),
            "ts": ts,
            "event": "order.created",
        })
    return rows


def write_vendor(path: Path, rows: list, columns: list) -> Path:
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    full_path = path / f"drop_{ts}.csv"
    with open(full_path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=columns, quoting=csv.QUOTE_MINIMAL)
        w.writeheader()
        w.writerows(rows)
    return full_path


def main():
    dropped = []
    for vendor, drop_fn, cols in [
        ("shopify", shopify_drop,
         ["id", "order_number", "email", "total_price", "currency",
          "created_at", "financial_status", "fulfillment_status"]),
        ("woocommerce", woocommerce_drop,
         ["order_id", "billing_email", "amount", "currency_code",
          "date_created_gmt", "status"]),
        ("raw_webhook", raw_webhook_drop,
         ["ev_id", "cust_email", "order_total_cents", "cur", "ts", "event"]),
    ]:
        rows = drop_fn()
        out_dir = {"shopify": SHOPIFY_DIR, "woocommerce": WOOCOMMERCE_DIR, "raw_webhook": RAW_DIR}[vendor]
        full = write_vendor(out_dir, rows, cols)
        dropped.append((vendor, str(full), len(rows)))
    print(json.dumps({
        "dropped": [{"vendor": v, "path": p, "rows": n} for v, p, n in dropped],
        "total_rows": sum(n for _, _, n in dropped),
    }, indent=2))


if __name__ == "__main__":
    main()
