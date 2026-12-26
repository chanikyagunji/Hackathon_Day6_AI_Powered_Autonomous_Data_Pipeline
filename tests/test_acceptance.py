"""The eight mandatory acceptance tests."""
import hashlib
import pytest
from pipeline import ai
from pipeline.loader import DATA_DIR, load
from pipeline.recovery import Staging
from pipeline.rules import detect


@pytest.fixture
def env(tmp_path):
    data = load()
    return data, Staging(data, tmp_path)


def get(staging, iid):
    return next((i for i in staging.incidents() if i["incident_id"] == iid), None)


def run(staging, iid):
    return staging.execute(iid, get(staging, iid)["action"], "tester", True)


def test_all_six_incidents_and_unknown(env):
    ids = {i["incident_id"] for i in detect(env[0])}
    assert ids == {f"INC-0{n}" for n in range(1, 7)} | {"UNK-RUN-108"}


def test_1_replay_twice_no_duplicates(env):
    data, s = env
    batch = data["orders"].query("batch_id == 'B-101'")
    assert s.replay_batch(batch) == 180
    rows = len(s.read())
    assert s.replay_batch(batch) == 0 and len(s.read()) == rows
    changed = batch.copy()
    changed.loc[changed.index[0], "quantity"] = 9      # different hash, same keys
    assert s.replay_batch(changed) == 0 and len(s.read()) == rows


def test_2_partial_load_restart(env):
    s = env[1]
    assert get(s, "INC-01")["metrics"]["missing"] == 180
    ok, status, card = run(s, "INC-01")
    assert ok and status == "RESOLVED" and card["after"]["residual"] == 0


def test_3_schema_change_detected(env):
    s = env[1]
    m = get(s, "INC-04")["metrics"]
    assert m["renamed"] == {"qty": "quantity"}
    assert m["type_changed"] == {"unit_price": "number -> string"}
    assert run(s, "INC-04")[1] == "PARTIALLY RESOLVED"   # source contract is still broken


def test_4_exact_payment_variance(env):
    data, s = env
    m = get(s, "INC-03")["metrics"]
    assert (len(m["missing"]), len(m["not_successful"]), len(m["duplicate"]), len(m["amount_mismatch"])) == (12, 5, 4, 6)
    o = data["orders"].query("batch_id == 'B-101'")
    value = (o.quantity * o.unit_price * (1 - o.discount)).round(2)
    pay = data["payments"].query("payment_status == 'SUCCESS'")
    assert m["variance"] == round(pay.amount.sum() - value.sum(), 2)
    assert run(s, "INC-03")[1] == "STILL OPEN"


def test_5_late_backfill(env):
    s = env[1]
    assert get(s, "INC-05")["metrics"]["missed"] == 11    # 14 late, 3 already loaded
    rows = len(s.read())
    assert run(s, "INC-05")[1] == "RESOLVED" and len(s.read()) == rows + 11


def test_6_before_after_and_rollback(env):
    s = env[1]
    for iid, residual in (("INC-02", 60), ("INC-06", 15)):
        ok, status, card = run(s, iid)
        assert status == "RESOLVED" and card["before"]["residual"] == residual and card["after"]["residual"] == 0
    assert s.rollback_last("tester")
    assert get(s, "INC-06")["residual"] == 15
    assert get(s, "INC-02") is None


def test_7_ai_unavailable(env):
    incidents = detect(env[0])
    def down(_):
        raise TimeoutError("service down")
    for i in incidents:
        assert ai.diagnose(i, transport=down)["mode"].startswith("DEMO MODE")
        assert ai.diagnose(i, enabled=False)["mode"].startswith("DEMO MODE")
    assert ai.diagnose(incidents[0], transport=lambda _: "not json {")["mode"].startswith("DEMO MODE")


def test_8_ai_proposal_rejected_and_approval_required(env):
    import json
    s = env[1]
    inc = get(s, "INC-01")
    reply = json.dumps({"incident_id": "INC-01", "summary": "s", "evidence_refs": list(inc["evidence"]) + ["FAKE-1"],
                        "likely_cause": "h", "recommended_actions": ["truncate_target"], "risks": [], "confidence": "low"})
    out = ai.diagnose(inc, transport=lambda _: reply)
    assert out["rejected_actions"] == ["truncate_target"] and "FAKE-1" not in out["evidence_refs"]
    rows = len(s.read())
    assert not s.execute("INC-01", "truncate_target", "tester", True)[0]
    assert not s.execute("INC-01", "restart_partial_load", "", False)[0]
    assert len(s.read()) == rows
    run(s, "INC-01")      # forbidden actions stay forbidden after the incident is closed
    assert "allow-list" in s.execute("INC-01", "truncate_target", "tester", True)[1]
    assert s.audit().outcome.str.startswith("REJECTED").sum() == 3


def test_raw_inputs_unchanged(env):
    s = env[1]
    digest = lambda: {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in DATA_DIR.iterdir()}
    before = digest()
    for iid in ["INC-01", "INC-02", "INC-03", "INC-04", "INC-05", "INC-06"]:
        run(s, iid)
    assert digest() == before
