# NorthStar Data Pipeline Reliability Platform (Model Hackathon, Day 06)

## Run
```bash
pip install -r requirements.txt
python generate_data.py      # optional: data/ is already committed
streamlit run app.py
python -m pytest -q          # mandatory acceptance tests
python make_report.py        # refresh docs/incident_report.md
```
Live AI is optional: `export ANTHROPIC_API_KEY=...`. Without it, explanations are labelled **DEMO MODE** and everything else works the same.

## Data (synthetic)
740 order rows, 492 payment rows, 8 runs. `batch_id` is added to runs and orders to link them. `orders_batch_pos_feed.csv` is the drifted feed, and `target_orders.csv` stands in for the warehouse table.

## Incidents
| ID | Scenario | Recovery simulation | Expected result |
|---|---|---|---|
| INC-01 | 320 of 500 loaded | idempotent restart | Resolved |
| INC-02 | batch loaded twice | dedupe on order_id | Resolved |
| INC-03 | payment mismatch | exception export only | Still open (needs Finance) |
| INC-04 | qty / text price drift | approved mapping | Partially resolved (source unfixed) |
| INC-05 | 11 late records missed | targeted backfill | Resolved |
| INC-06 | 15% invalid rows | quarantine | Resolved (rows await correction) |
| UNK-RUN-108 | error with no detail | none | Needs investigation |

## Severity and priority
Severity conditions are in `SEVERITY_DOC` in `pipeline/rules.py` and shown on each incident.
Priority score = severity (Critical 40, High 30, Medium 20, Low 10, Needs investigation 15) + 25 x min(1, records/500) + 25 x min(1, value at risk/500000) + 10 x pipeline criticality.

## Advanced requirements
Choose as your three: **A1** idempotency (`processed_batches`, test 1), **A5** approval and audit (Audit tab, test 8), **A8** before/after scorecard (test 6).
Also present: A2 (`blocked_downstream`), A3 (watermark/backfill), A4 (JSON contract), A6 (score), A7 (schema diff).

## Acceptance tests
| # | Requirement | Test |
|---|---|---|
| 1 | Replay adds no duplicates | test_1_replay_twice_no_duplicates |
| 2 | Partial load restart | test_2_partial_load_restart |
| 3 | Schema change shown | test_3_schema_change_detected |
| 4 | Exact payment variance | test_4_exact_payment_variance |
| 5 | Late records | test_5_late_backfill |
| 6 | Before/after for 2+ simulations | test_6_before_after_and_rollback |
| 7 | AI unavailable | test_7_ai_unavailable |
| 8 | AI proposal rejected | test_8_ai_proposal_rejected_and_approval_required |

## Known limitations
- The live AI call has only been exercised with stubbed responses, not the real API.
- Schema and payment rules are tied to the `pos_ingestion` and `payments_reconciliation` pipeline names; the quality rule runs for runs listed in the quality results.
- The approver name is typed, not authenticated.
- Single-user local demo; SQLite staging is rewritten per operation.
- Rollback restores the previous snapshot and clears the batch registry; loads still dedupe by order_id.
- Delivery events have no source data, so RUN-108 stays unexplained.

## Evidence
- [Demo recording](docs/demo.webm) (silent screen capture)
- [Acceptance test results](docs/test_results.txt)
- [Incident report](docs/incident_report.md) and [architecture](docs/architecture.md)
- Screenshots: [dashboard](docs/screenshot_dashboard.png), [recovery](docs/screenshot_recovery.png), [audit](docs/screenshot_audit.png)
