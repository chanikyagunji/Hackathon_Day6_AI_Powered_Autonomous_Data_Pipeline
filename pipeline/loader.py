"""Read-only loading of the input package. Nothing here writes to data/."""
import json
from pathlib import Path
import pandas as pd

DATA_DIR = Path(__file__).resolve().parent.parent / "data"


def load(data_dir=DATA_DIR):
    d = Path(data_dir)
    csv = lambda n: pd.read_csv(d / n, keep_default_na=False)
    cfg = json.loads((d / "pipeline_config.json").read_text())
    data = {n: csv(f"{n}.csv") for n in ["pipeline_runs", "pipeline_tasks", "pipeline_logs",
                                         "data_quality_results", "inventory_snapshot"]}
    data.update({k: csv(v) for k, v in cfg["sources"].items()})
    data["config"] = cfg
    data["contract"] = json.loads((d / "schema_contract.json").read_text())
    return data


def run_view(data):
    """Mission A: one row per run with duration, failure stage and count mismatches."""
    runs = data["pipeline_runs"].copy()
    tasks = data["pipeline_tasks"]
    runs["duration_s"] = (pd.to_datetime(runs.end_time) - pd.to_datetime(runs.start_time)).dt.total_seconds().astype(int)
    failed = tasks[tasks.task_status == "FAILED"].groupby("run_id").task_name.first()
    skipped = tasks[tasks.task_status == "SKIPPED"].groupby("run_id").task_name.agg(", ".join)
    runs["failure_stage"] = runs.run_id.map(failed).fillna("")
    runs["blocked_downstream"] = runs.run_id.map(skipped).fillna("")   # A2
    runs["restart_from"] = runs.failure_stage
    runs["count_mismatch"] = runs.source_count - runs.rejected_count - runs.loaded_count
    return runs
