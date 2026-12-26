"""Deterministic detection, severity, impact and priority. No AI is used in this module.

Every rule reads the *current target* passed in, so the same code verifies a recovery.
"""
from datetime import date
import pandas as pd

SEVERITY_WEIGHT = {"Critical": 40, "High": 30, "Medium": 20, "Low": 10, "Needs investigation": 15}
SEVERITY_DOC = {
    "R1_PARTIAL_LOAD": "Critical if >=20% of the batch is missing, else High",
    "R2_DUPLICATE_KEY": "Critical if extra rows are >=50% of distinct keys in the batch, else High",
    "R3_PAYMENT_RECON": "Critical if absolute variance >=2% of order value, High if >=0.5%, else Medium",
    "R4_SCHEMA_DRIFT": "High if a contract column is missing or changed type, else Medium",
    "R5_LATE_ARRIVING": "High if missed records are >=10% of the batch, else Medium",
    "R6_DQ_THRESHOLD": "Critical if failure rate >=3x threshold, else High",
    "R0_UNEXPLAINED": "Needs investigation: run failed and no rule has enough evidence",
}


def value(df):
    """Net order value; rows that cannot be parsed contribute 0."""
    q = pd.to_numeric(df.get("quantity", df.get("qty")), errors="coerce")
    p = pd.to_numeric(df.unit_price.astype(str).str.replace("INR ", ""), errors="coerce")
    disc = pd.to_numeric(df.discount, errors="coerce")
    return (q * p * (1 - disc)).fillna(0)


def money(x):
    return round(float(x), 2)


def _valid_date(s):
    try:
        date.fromisoformat(str(s))
        return True
    except ValueError:
        return False


def invalid_mask(df, products):
    checks = {
        "non_positive_quantity": pd.to_numeric(df.quantity, errors="coerce").fillna(0) <= 0,
        "invalid_order_date": ~df.order_date.map(_valid_date).astype(bool),
        "missing_product_fk": ~df.product_id.isin(products),
    }
    return checks, pd.concat(checks.values(), axis=1).any(axis=1)


def infer_type(series):
    vals = [str(v) for v in series if str(v) != ""]
    if not vals:
        return "string"
    for name, fn in (("integer", int), ("number", float), ("date", date.fromisoformat)):
        ok = 0
        for v in vals:
            try:
                fn(v)
                ok += 1
            except ValueError:
                pass
        if ok / len(vals) >= 0.9:      # a few bad values are a quality issue, not drift
            return name
    return "string"


def schema_diff(df, contract, renames=None):
    renames = renames or {}
    added = [c for c in df.columns if c not in contract]
    removed = [c for c in contract if c not in df.columns]
    renamed = {a: renames[a] for a in added if renames.get(a) in removed}
    changed = {}
    for c in df.columns:
        want = contract.get(c)
        if want:
            got = infer_type(df[c])
            if got != want and not (want == "number" and got == "integer"):
                changed[c] = f"{want} -> {got}"
    return {"added": [a for a in added if a not in renamed],
            "removed": [r for r in removed if r not in renamed.values()],
            "renamed": renamed, "type_changed": changed}


def detect(data, target=None):
    target = data["target"] if target is None else target
    cfg, runs, logs = data["config"], data["pipeline_runs"], data["pipeline_logs"]
    orders, out = data["orders"], []
    products = set(data["inventory_snapshot"].product_id)

    def add(inc_id, rule, run, severity, title, residual, metrics, evidence, impact, cause, action):
        run_logs = logs[(logs.run_id == run.run_id) & (logs.severity != "INFO" if rule != "R2_DUPLICATE_KEY" else True)]
        refs = {f"LOG-{i}": f"{r.timestamp} {r.stage} {r.severity} {r.error_code} {r.message}".strip()
                for i, r in run_logs.iterrows()}
        refs.update({f"CHK-{n+1}": e for n, e in enumerate(evidence)})
        out.append(dict(incident_id=inc_id, rule=rule, rule_condition=SEVERITY_DOC[rule], run_id=run.run_id,
                        pipeline=run.pipeline_name, batch_id=run.batch_id, severity=severity, title=title,
                        stage=next(iter(data["pipeline_tasks"].query(
                            "run_id == @run.run_id and task_status == 'FAILED'").task_name), "")
                        or (run_logs.stage.iloc[-1] if len(run_logs) else "unknown"),
                        residual=int(residual), metrics=metrics, evidence=refs, impact=impact,
                        likely_cause=cause, action=action))

    matched = set()
    for run in runs.itertuples():
        src = orders[orders.batch_id == run.batch_id]
        tgt = target[target.batch_id == run.batch_id]
        missing = src[~src.order_id.isin(tgt.order_id)]

        # R1 partial load
        if run.status == "FAILED" and run.processed_count > 0 and run.loaded_count < run.processed_count:
            matched.add(run.run_id)
            if len(missing):
                share = len(missing) / len(src)
                add("INC-01", "R1_PARTIAL_LOAD", run, "Critical" if share >= .2 else "High",
                    "Partial pipeline load", len(missing),
                    {"source_rows": len(src), "in_target": int(tgt.order_id.nunique()), "missing": len(missing)},
                    [f"Run status FAILED; source={run.source_count}, loaded={run.loaded_count}",
                     f"Target holds {tgt.order_id.nunique()} of {len(src)} order_ids for {run.batch_id}"],
                    {"missing_order_count": len(missing), "value_at_risk": money(value(missing).sum()),
                     "affected_products": int(missing.product_id.nunique()),
                     "metrics_at_risk": ["daily revenue", "order count"]},
                    "Load was interrupted after some chunks had committed", "restart_partial_load")

        # R2 duplicates (once per batch, attributed to the latest run)
        dup = tgt[tgt.duplicated("order_id", keep="first")]
        if len(dup) and run.run_id == runs[runs.batch_id == run.batch_id].run_id.max():
            same = runs[runs.batch_id == run.batch_id]
            matched.update(same.run_id)
            share = len(dup) / tgt.order_id.nunique()
            add("INC-02", "R2_DUPLICATE_KEY", run, "Critical" if share >= .5 else "High",
                "Duplicate batch after retry", len(dup),
                {"target_rows": len(tgt), "distinct_order_ids": int(tgt.order_id.nunique()), "extra_rows": len(dup)},
                [f"{dup.order_id.nunique()} order_id values appear more than once (business key: order_id)",
                 f"Batch {run.batch_id} was processed by {', '.join(same.run_id)}"],
                {"duplicate_order_count": len(dup), "value_at_risk": money(value(dup).sum()),
                 "affected_products": int(dup.product_id.nunique()),
                 "metrics_at_risk": ["daily revenue (overstated)", "order count"]},
                "Retry appended a batch whose first attempt had already committed", "deduplicate")

        # R3 payment reconciliation
        if run.pipeline_name == "payments_reconciliation":
            matched.add(run.run_id)
            pay = data["payments"]
            ok = pay[pay.payment_status == "SUCCESS"]
            expected = src.set_index("order_id").assign(v=value(src).values).v.round(2)
            missing_ref = sorted(set(expected.index) - set(pay.order_id))
            unpaid = sorted(set(expected.index) & set(pay.order_id) - set(ok.order_id))
            dups = sorted(ok[ok.order_id.duplicated()].order_id.unique())
            first = ok.drop_duplicates("order_id").set_index("order_id").amount
            common = expected.index.intersection(first.index)
            diff = (first[common] - expected[common]).round(2)
            mism = sorted(diff[diff.abs() > cfg["thresholds"]["payment_tolerance"]].index)
            orphan = sorted(set(ok.order_id) - set(expected.index))
            variance = money(ok.amount.sum() - expected.sum())
            issues = len(missing_ref) + len(unpaid) + len(dups) + len(mism) + len(orphan)
            if issues:
                pct = abs(variance) / expected.sum()
                add("INC-03", "R3_PAYMENT_RECON", run,
                    "Critical" if pct >= .02 else "High" if pct >= .005 else "Medium",
                    "Payment reconciliation mismatch", issues,
                    {"orders": len(expected), "successful_payment_rows": len(ok),
                     "order_value": money(expected.sum()), "paid_value": money(ok.amount.sum()),
                     "variance": variance, "missing": missing_ref, "not_successful": unpaid,
                     "duplicate": dups, "amount_mismatch": mism, "orphan": orphan},
                    [f"Order value {money(expected.sum())}, successful payments {money(ok.amount.sum())}, variance {variance}",
                     f"missing={len(missing_ref)}, not successful={len(unpaid)}, duplicate={len(dups)}, mismatched={len(mism)}"],
                    {"payment_amount_difference": variance, "value_at_risk": abs(variance),
                     "affected_orders": issues, "metrics_at_risk": ["collected revenue", "paid order count"]},
                    "Payment feed is incomplete and contains repeated and altered amounts", "export_reconciliation")

        # R4 schema drift
        if run.pipeline_name == "pos_ingestion":
            matched.add(run.run_id)
            feed = data["pos_orders"]
            diff = schema_diff(feed, data["contract"]["orders"],
                               cfg["schema_mappings"]["pos_orders"]["rename"])
            fields = sum(len(v) for v in diff.values())
            absent = feed[~feed.order_id.isin(target.order_id)]
            if fields:
                breaking = diff["removed"] or diff["renamed"] or diff["type_changed"]
                add("INC-04", "R4_SCHEMA_DRIFT", run, "High" if breaking else "Medium", "Schema drift",
                    fields + len(absent), {**diff, "rows_not_ingested": len(absent)},
                    [f"added={diff['added']} removed={diff['removed']}",
                     f"renamed={diff['renamed']} type_changed={diff['type_changed']}"],
                    {"delayed_records": len(absent), "value_at_risk": money(value(absent).sum()),
                     "affected_products": int(absent.product_id.nunique()),
                     "metrics_at_risk": ["store channel revenue"]},
                    "Source system renamed a column and changed a data type", "apply_schema_mapping")

        # R5 late arriving
        mark = cfg["watermarks"].get(run.pipeline_name)
        if mark:
            matched.add(run.run_id)
            late = src[(src.order_date <= mark) & ~src.order_id.isin(tgt.order_id)]
            if len(late):
                add("INC-05", "R5_LATE_ARRIVING", run, "High" if len(late) / len(src) >= .1 else "Medium",
                    "Late-arriving data missed", len(late),
                    {"watermark": mark, "older_than_watermark": int((src.order_date <= mark).sum()),
                     "missed": len(late), "missed_order_ids": sorted(late.order_id)},
                    [f"Watermark {mark}; {int((src.order_date <= mark).sum())} batch rows are not newer than it",
                     f"{len(late)} of them are absent from target; earliest date {late.order_date.min()}"],
                    {"delayed_records": len(late), "value_at_risk": money(value(late).sum()),
                     "affected_products": int(late.product_id.nunique()),
                     "metrics_at_risk": ["historical daily revenue", "delivery SLA metrics"]},
                    "Incremental filter on event date drops records that arrive late", "backfill_late")

        # R6 data quality threshold
        if run.run_id in set(data["data_quality_results"].run_id):
            matched.add(run.run_id)
            checks, bad = invalid_mask(src, products)
            rate = bad.mean()
            limit = cfg["thresholds"]["dq_max_failure_rate"]
            bad_in_target = tgt[invalid_mask(tgt, products)[1]] if len(tgt) else tgt
            if rate > limit and len(bad_in_target):
                add("INC-06", "R6_DQ_THRESHOLD", run, "Critical" if rate >= 3 * limit else "High",
                    "Data-quality threshold breach", len(bad_in_target),
                    {"checked": len(src), "failed_rows": int(bad.sum()), "rate": round(float(rate), 4),
                     "threshold": limit, **{k: int(v.sum()) for k, v in checks.items()},
                     "decision": "QUARANTINE invalid rows, keep valid rows"},
                    [f"{int(bad.sum())}/{len(src)} rows fail ({rate:.1%}) against a {limit:.0%} limit"]
                    + [f"{k}: {int(v.sum())} rows" for k, v in checks.items()],
                    {"invalid_rows": len(bad_in_target),
                     "value_at_risk": money(value(bad_in_target).abs().sum()),
                     "affected_products": int(bad_in_target.product_id.nunique()),
                     "metrics_at_risk": ["revenue", "inventory demand", "delivery metrics"]},
                    "Invalid source values passed because the job continues on warnings", "quarantine_invalid")

    # Anything failed that no rule covers: say so instead of guessing
    for run in runs[runs.status.isin(["FAILED", "TIMEOUT"]) & ~runs.run_id.isin(matched)].itertuples():
        add(f"UNK-{run.run_id}", "R0_UNEXPLAINED", run, "Needs investigation", "Unexplained failure", 1, {},
            ["No deterministic rule has sufficient evidence for this failure"],
            {"value_at_risk": 0, "metrics_at_risk": ["delivery metrics"]}, "Needs investigation", None)

    return prioritise(out, cfg)


def prioritise(incidents, cfg):
    """A6: severity (10-40) + 25*records/500 + 25*value/500000 (both capped) + 10*criticality."""
    for i in incidents:
        m = i["impact"]
        records = next((m[k] for k in ("missing_order_count", "duplicate_order_count", "affected_orders",
                                       "delayed_records", "invalid_rows") if k in m), 0)
        parts = {"severity": SEVERITY_WEIGHT[i["severity"]],
                 "records": round(25 * min(1, records / 500), 1),
                 "value": round(25 * min(1, m.get("value_at_risk", 0) / 500000), 1),
                 "criticality": round(10 * cfg["criticality"].get(i["pipeline"], .5), 1)}
        i["score_parts"], i["score"] = parts, round(sum(parts.values()), 1)
    return sorted(incidents, key=lambda i: -i["score"])
