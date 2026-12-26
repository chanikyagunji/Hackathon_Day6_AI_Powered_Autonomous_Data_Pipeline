"""Controlled, reversible simulations on a SQLite staging copy. data/ is never written."""
import hashlib, json, sqlite3
from datetime import datetime
from pathlib import Path
import pandas as pd
from .rules import detect, invalid_mask

OUT_DIR = Path(__file__).resolve().parent.parent / "recovery_output"


class Staging:
    def __init__(self, data, out_dir=OUT_DIR):
        self.data = data
        self.out = Path(out_dir)
        self.out.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.out / "recovery.db", check_same_thread=False)
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS processed_batches(batch_id TEXT, content_hash TEXT, processed_at TEXT,
              PRIMARY KEY(batch_id, content_hash));
          CREATE TABLE IF NOT EXISTS audit(id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT, approver TEXT,
              incident_id TEXT, action TEXT, batch_id TEXT, outcome TEXT, before TEXT, after TEXT);
          CREATE TABLE IF NOT EXISTS snapshots(audit_id INTEGER, target TEXT, quarantine TEXT, restored INTEGER DEFAULT 0);""")
        if not self.db.execute("SELECT name FROM sqlite_master WHERE name='target'").fetchone():
            self.reset()

    def reset(self):
        self._save("target", self.data["target"])
        self._save("quarantine", self.data["target"].iloc[0:0])
        with self.db:
            self.db.execute("DELETE FROM processed_batches")
            self.db.execute("DELETE FROM snapshots")

    def _save(self, table, df):
        df.astype(str).to_sql(table, self.db, if_exists="replace", index=False)

    def read(self, table="target"):
        df = pd.read_sql(f"SELECT * FROM {table}", self.db)  # table names are internal constants
        for c in ("quantity", "unit_price", "discount"):
            df[c] = pd.to_numeric(df[c], errors="coerce")
        return df

    def audit(self):
        return pd.read_sql("SELECT * FROM audit ORDER BY id", self.db)

    def incidents(self):
        return detect(self.data, self.read())

    # ---- A1: idempotent batch load ----
    def replay_batch(self, batch):
        """Insert only unseen order_ids. A registered identical batch is skipped outright."""
        batch = batch.astype(str)
        bid = batch.batch_id.iloc[0]
        digest = hashlib.sha256(batch.to_csv(index=False).encode()).hexdigest()
        if self.db.execute("SELECT 1 FROM processed_batches WHERE batch_id=? AND content_hash=?",
                           (bid, digest)).fetchone():
            return 0
        current = self.read()
        new = batch[~batch.order_id.isin(current.order_id)].drop_duplicates("order_id")
        self._save("target", pd.concat([current.astype(str), new], ignore_index=True))
        with self.db:
            self.db.execute("INSERT INTO processed_batches VALUES(?,?,?)",
                            (bid, digest, datetime.now().isoformat(timespec="seconds")))
        return len(new)

    # ---- operations ----
    def _apply(self, inc):
        d, action = self.data, inc["action"]
        batch = d["orders"][d["orders"].batch_id == inc["batch_id"]]
        tgt = self.read().astype(str)
        if action == "restart_partial_load":
            self.replay_batch(batch)
        elif action == "backfill_late":
            self.replay_batch(batch[batch.order_id.isin(inc["metrics"]["missed_order_ids"])])
        elif action == "apply_schema_mapping":
            m = d["config"]["schema_mappings"]["pos_orders"]
            feed = d["pos_orders"].rename(columns=m["rename"])
            for col, prefix in m["strip_prefix"].items():
                feed[col] = feed[col].astype(str).str.removeprefix(prefix)
            self.replay_batch(feed[tgt.columns])
        elif action in ("deduplicate", "quarantine_invalid"):
            in_batch = tgt.batch_id == inc["batch_id"]
            if action == "deduplicate":
                bad = in_batch & tgt.duplicated("order_id", keep="first")
            else:
                products = set(d["inventory_snapshot"].product_id)
                bad = in_batch & invalid_mask(tgt, products)[1]
            q = self.read("quarantine").astype(str)
            self._save("quarantine", pd.concat([q, tgt[bad]], ignore_index=True))
            self._save("target", tgt[~bad])
        elif action == "export_reconciliation":
            rows = [(k, o) for k in ("missing", "not_successful", "duplicate", "amount_mismatch", "orphan")
                    for o in inc["metrics"][k]]
            pd.DataFrame(rows, columns=["exception", "order_id"]).to_csv(
                self.out / "reconciliation_exceptions.csv", index=False)

    def _log(self, approver, incident_id, action, batch, outcome, before, after):
        with self.db:
            return self.db.execute(
                "INSERT INTO audit(ts,approver,incident_id,action,batch_id,outcome,before,after) VALUES(?,?,?,?,?,?,?,?)",
                (datetime.now().isoformat(timespec="seconds"), approver, incident_id, action, batch, outcome,
                 json.dumps(before), json.dumps(after))).lastrowid

    def snapshot_metrics(self, incident_id):
        inc = next((i for i in self.incidents() if i["incident_id"] == incident_id), None)
        tgt = self.read()
        return {"residual": inc["residual"] if inc else 0, "target_rows": len(tgt),
                "quarantined_rows": len(self.read("quarantine"))}

    def execute(self, incident_id, action, approver="", confirmed=False):
        """A5: the only way to change staging. Returns (ok, message, scorecard)."""
        inc = next((i for i in self.incidents() if i["incident_id"] == incident_id), None)
        reason = None
        if action not in self.data["config"]["allowed_recovery_operations"]:
            reason = "action is not on the allow-list"
        elif inc is None:
            reason = "incident is not open"
        elif action != inc["action"]:
            reason = "action does not match this incident"
        elif not (approver.strip() and confirmed):
            reason = "human approval (name and confirmation) is required"
        if reason:
            self._log(approver, incident_id, action, inc["batch_id"] if inc else "", f"REJECTED: {reason}", {}, {})
            return False, reason, None
        before = self.snapshot_metrics(incident_id)
        snap = (self.read().to_json(orient="split"), self.read("quarantine").to_json(orient="split"))
        self._apply(inc)
        after = self.snapshot_metrics(incident_id)
        status = ("RESOLVED" if after["residual"] == 0 else
                  "PARTIALLY RESOLVED" if after["residual"] < before["residual"] else "STILL OPEN")
        aid = self._log(approver.strip(), incident_id, action, inc["batch_id"], status, before, after)
        with self.db:
            self.db.execute("INSERT INTO snapshots(audit_id,target,quarantine) VALUES(?,?,?)", (aid, *snap))
        return True, status, {"before": before, "after": after, "status": status}

    def rollback_last(self, approver):
        row = self.db.execute("SELECT rowid,audit_id,target,quarantine FROM snapshots "
                              "WHERE restored=0 ORDER BY rowid DESC LIMIT 1").fetchone()
        if not row or not approver.strip():
            return False
        from io import StringIO
        for table, blob in (("target", row[2]), ("quarantine", row[3])):
            self._save(table, pd.read_json(StringIO(blob), orient="split", dtype=False, convert_dates=False))
        with self.db:
            self.db.execute("UPDATE snapshots SET restored=1 WHERE rowid=?", (row[0],))
            # forget batch registrations so a rolled-back load can be replayed
            self.db.execute("DELETE FROM processed_batches")
        self._log(approver.strip(), "", "rollback", "", f"ROLLED BACK audit #{row[1]}", {}, {})
        return True
