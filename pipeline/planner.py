"""Mission E: ordered recovery plans."""


def step(kind, action, purpose, precondition, expected, risk, rollback):
    return {"type": kind, "action": action, "purpose": purpose, "precondition": precondition,
            "expected_result": expected, "risk": risk, "rollback_containment": rollback}


AUTO, HUMAN = "Automated check (read-only)", "Requires human approval"

CHANGE = {
    "restart_partial_load": ("Upsert the full source batch into staging by order_id",
                             "All batch order_ids present exactly once", "Stale source file would load old values"),
    "deduplicate": ("Move repeat rows (business key order_id) to quarantine",
                    "One row per order_id", "Rows sharing a key but differing need manual review"),
    "apply_schema_mapping": ("Apply the configured rename and type parsing, then load to staging",
                             "Feed rows load under the contract schema", "A wrong mapping corrupts quantities or prices"),
    "backfill_late": ("Insert only the missed late order_ids; leave the watermark unchanged",
                      "Missed records present; no history reload", "Published daily totals will change"),
    "quarantine_invalid": ("Move invalid rows to quarantine; keep valid rows",
                           "No invalid rows in staging target", "Totals exclude quarantined orders until corrected"),
    "export_reconciliation": ("Write an exception list for Finance; no amounts are changed",
                              "Exception CSV for manual follow-up", "Variance stays open until the payment source is fixed"),
}


def plan(inc):
    if not inc["action"]:
        return [step(AUTO, "Collect full task logs and source availability", "Find the cause",
                     "Log access", "Cause identified or escalated", "None", "Keep downstream stages blocked")]
    what, expected, risk = CHANGE[inc["action"]]
    return [
        step(AUTO, "Recount source and target for the batch", "Confirm the incident still exists",
             "Inputs readable", "Counts match the incident evidence", "None", "Nothing is changed"),
        step("Manual containment (not automated)", "Hold downstream publish for this batch", "Stop bad figures reaching the dashboard",
             "Incident open", "Dashboard marked incomplete", "Dashboard is delayed", "Release the hold"),
        step(HUMAN, what, "Repair the staging copy", "Named approver confirms; input snapshot saved",
             expected, risk, "Restore the pre-action staging snapshot"),
        step(AUTO, "Re-run all detection rules on staging", "Verify the recovery", "Action finished",
             "Residual count is zero, otherwise incident stays open", "None", "Roll back if counts worsen"),
    ]
