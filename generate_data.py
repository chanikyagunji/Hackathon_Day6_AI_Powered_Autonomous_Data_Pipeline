"""Writes the deterministic synthetic input package into data/ (seeded, safe to re-run)."""
import csv, json, random
from pathlib import Path

D = Path(__file__).parent / "data"
ORDER_COLS = ["order_id", "customer_id", "product_id", "order_date", "quantity",
              "unit_price", "discount", "source_system", "batch_id"]


def write(name, cols, rows):
    with open(D / name, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        w.writerows(rows)


def main():
    D.mkdir(exist_ok=True)
    rnd = random.Random(6)

    def orders(batch, start, n, date="2026-12-25"):
        return [dict(order_id=f"O{start+i:05d}", customer_id=f"C{rnd.randint(1,200):04d}",
                     product_id=f"P{rnd.randint(1,50):03d}", order_date=date,
                     quantity=rnd.randint(1, 5), unit_price=rnd.randrange(100, 2000, 50),
                     discount=rnd.choice([0, 0.05, 0.1]),
                     source_system=rnd.choice(["web", "store", "app"]), batch_id=batch)
                for i in range(n)]

    b101 = orders("B-101", 1, 500)                    # INC-01 partial load
    b102 = orders("B-102", 1001, 60)                  # INC-02 duplicate after retry
    b106 = orders("B-106", 2001, 80)                  # INC-05 late arriving
    for r in b106[:14]:
        r["order_date"] = rnd.choice(["2026-12-20", "2026-12-21", "2026-12-22"])
    b107 = orders("B-107", 3001, 100)                 # INC-06 quality breach
    for r in b107[:6]:
        r["quantity"] = -r["quantity"]
    for r in b107[6:11]:
        r["order_date"] = "2026-13-45"
    for r in b107[11:15]:
        r["product_id"] = "P999"
    write("orders_batch.csv", ORDER_COLS, b101 + b102 + b106 + b107)

    # INC-04: source renamed quantity -> qty and turned unit_price into text
    drift_cols = [c if c != "quantity" else "qty" for c in ORDER_COLS]
    drift = []
    for r in orders("B-105", 4001, 40):
        r["qty"] = r.pop("quantity")
        r["unit_price"] = f"INR {r['unit_price']}"
        drift.append(r)
    write("orders_batch_pos_feed.csv", drift_cols, drift)

    # "warehouse" target before any recovery (never modified by the app)
    target = b101[:320] + b102 + b102 + b106[14:] + b106[:3] + b107
    write("target_orders.csv", ORDER_COLS, target)

    # INC-03 payments for the 500 orders of B-101
    pays = []
    for i, o in enumerate(b101):
        amt = round(o["quantity"] * o["unit_price"] * (1 - o["discount"]), 2)
        if i < 12:                       # missing
            continue
        status = "FAILED" if i < 17 else "SUCCESS"
        if 17 <= i < 23:                 # amount mismatch
            amt = round(amt - 75, 2)
        pays.append(dict(payment_id=f"PAY{i+1:05d}", order_id=o["order_id"], amount=amt,
                         payment_status=status, payment_time="2026-12-25T18:00:00"))
    for n, p in enumerate(pays[50:54]):  # duplicate successful payments
        pays.append(dict(p, payment_id=f"PAYDUP{n+1}"))
    write("payments_batch.csv", ["payment_id", "order_id", "amount", "payment_status", "payment_time"], pays)

    write("inventory_snapshot.csv", ["product_id", "snapshot_date", "available_quantity", "warehouse_id"],
          [dict(product_id=f"P{i:03d}", snapshot_date="2026-12-25",
                available_quantity=rnd.randint(0, 500), warehouse_id=f"W{1+i%3}") for i in range(1, 51)])

    run_cols = ["run_id", "pipeline_name", "start_time", "end_time", "status", "source_count",
                "processed_count", "rejected_count", "loaded_count", "batch_id"]
    spec = [  # run, pipeline, hour, minutes, status, src, proc, rej, loaded, batch
        ("RUN-101", "orders_daily", 1, 14, "FAILED", 500, 500, 0, 320, "B-101"),
        ("RUN-102", "orders_replication", 2, 30, "TIMEOUT", 60, 60, 0, 60, "B-102"),
        ("RUN-103", "orders_replication", 3, 6, "SUCCESS", 60, 60, 0, 60, "B-102"),
        ("RUN-104", "payments_reconciliation", 4, 5, "SUCCESS_WITH_WARNINGS", len(pays), len(pays), 0, len(pays), "B-101"),
        ("RUN-105", "pos_ingestion", 4, 2, "FAILED", 40, 0, 40, 0, "B-105"),
        ("RUN-106", "orders_incremental", 5, 7, "SUCCESS", 80, 66, 0, 66, "B-106"),
        ("RUN-107", "orders_quality", 6, 9, "SUCCESS_WITH_WARNINGS", 100, 100, 0, 100, "B-107"),
        ("RUN-108", "delivery_events", 7, 3, "FAILED", 0, 0, 0, 0, "B-108"),
    ]
    write("pipeline_runs.csv", run_cols, [dict(zip(run_cols, [
        r, p, f"2026-12-26T{h:02d}:00:00", f"2026-12-26T{h:02d}:{m:02d}:00", s, a, b, c, d, batch]))
        for r, p, h, m, s, a, b, c, d, batch in spec])

    stages = ["extract", "validate", "load", "reconcile", "publish_dashboard"]
    failed_at = {"RUN-101": "load", "RUN-102": "load", "RUN-105": "validate", "RUN-108": "extract"}
    tasks = []
    for r, p, h, m, s, src, proc, rej, loaded, b in spec:
        blocked = False
        for i, st in enumerate(stages):
            fail = failed_at.get(r) == st
            status = "SKIPPED" if blocked else ("FAILED" if fail else "SUCCESS")
            written = 0 if blocked else (loaded if st in ("load", "reconcile", "publish_dashboard") else (proc if st == "validate" else src))
            tasks.append(dict(run_id=r, task_id=f"{r}-T{i+1}", task_name=st, task_status=status,
                              duration_seconds=0 if blocked else m * 12,
                              rows_read=0 if blocked else src, rows_written=written))
            blocked = blocked or fail
    write("pipeline_tasks.csv", list(tasks[0]), tasks)

    logs = [("01:13:40", "RUN-101", "load", "ERROR", "E_CONN_RESET", "Target connection reset after committing 320 of 500 rows (autocommit chunks)"),
            ("02:30:00", "RUN-102", "load", "ERROR", "E_TIMEOUT", "Client timeout waiting for load acknowledgement; server commit state unknown"),
            ("03:00:05", "RUN-103", "extract", "WARN", "W_RETRY", "Retrying batch B-102 after timeout in RUN-102"),
            ("03:05:50", "RUN-103", "load", "INFO", "", "Appended 60 rows from batch B-102 (insert mode, no merge key)"),
            ("04:04:30", "RUN-104", "reconcile", "WARN", "W_RECON", "Order total and successful payment total differ"),
            ("04:01:10", "RUN-105", "validate", "ERROR", "E_SCHEMA", "Required column 'quantity' not found; unexpected column 'qty'"),
            ("05:02:00", "RUN-106", "extract", "WARN", "W_WATERMARK", "14 records have order_date earlier than watermark; filtered out"),
            ("06:05:00", "RUN-107", "validate", "WARN", "W_DQ", "Data quality failures detected; job configured to continue"),
            ("07:02:59", "RUN-108", "extract", "ERROR", "E_UNKNOWN", "Task exited with code 1")]
    write("pipeline_logs.csv", ["timestamp", "run_id", "stage", "severity", "error_code", "message"],
          [dict(zip(["timestamp", "run_id", "stage", "severity", "error_code", "message"],
                    (f"2026-12-26T{t}", *rest))) for t, *rest in logs])

    write("data_quality_results.csv", ["run_id", "rule_name", "checked_count", "failed_count", "status"],
          [dict(run_id="RUN-107", rule_name=n, checked_count=100, failed_count=f, status=s) for n, f, s in
           [("non_positive_quantity", 6, "FAIL"), ("invalid_order_date", 5, "FAIL"), ("missing_product_fk", 4, "FAIL")]])

    types = dict(order_id="string", customer_id="string", product_id="string", order_date="date",
                 quantity="integer", unit_price="number", discount="number",
                 source_system="string", batch_id="string")
    (D / "schema_contract.json").write_text(json.dumps({"orders": types}, indent=2))
    (D / "pipeline_config.json").write_text(json.dumps({
        "sources": {"orders": "orders_batch.csv", "pos_orders": "orders_batch_pos_feed.csv",
                    "target": "target_orders.csv", "payments": "payments_batch.csv"},
        "thresholds": {"dq_max_failure_rate": 0.05, "payment_tolerance": 0.01},
        "retry_limit": 2,
        "watermarks": {"orders_incremental": "2026-12-23"},
        "criticality": {"orders_daily": 1.0, "payments_reconciliation": 1.0, "orders_replication": 0.8,
                        "orders_incremental": 0.6, "orders_quality": 0.7, "pos_ingestion": 0.7, "delivery_events": 0.5},
        "schema_mappings": {"pos_orders": {"rename": {"qty": "quantity"}, "strip_prefix": {"unit_price": "INR "}}},
        "allowed_recovery_operations": ["restart_partial_load", "deduplicate", "apply_schema_mapping",
                                        "backfill_late", "quarantine_invalid", "export_reconciliation"]},
        indent=2))


if __name__ == "__main__":
    main()
