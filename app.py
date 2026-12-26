"""NorthStar incident console.  Run: streamlit run app.py"""
import pandas as pd
import streamlit as st
from pipeline import ai, planner
from pipeline.loader import load, run_view
from pipeline.recovery import Staging
from pipeline.rules import SEVERITY_DOC, detect

st.set_page_config(page_title="NorthStar Data Reliability", layout="wide")


@st.cache_resource
def boot():
    data = load()
    return data, Staging(data)


data, staging = boot()
baseline = {i["incident_id"]: i for i in detect(data)}
current = {i["incident_id"]: i for i in staging.incidents()}

with st.sidebar:
    ai_on = st.toggle("AI assistant enabled", value=True)
    approver = st.text_input("Approver name")
    if st.button("Roll back last action"):
        st.session_state.flash = "Rolled back" if staging.rollback_last(approver) else "Nothing to roll back, or no approver name"
        st.rerun()
    if st.button("Reset staging"):
        staging.reset()
        st.session_state.clear()
        st.rerun()
    st.caption("Raw files in data/ are read-only. Changes go to recovery_output/.")

st.title("Pipeline incident console")
notice = st.empty()  # always present, so the tabs below keep their place across reruns
if "flash" in st.session_state:
    notice.info(st.session_state.pop("flash"))


def status(iid):
    if iid not in current:
        return "Resolved"
    return "Partially resolved" if current[iid]["residual"] < baseline[iid]["residual"] else "Open"


c = st.columns(3)
c[0].metric("Open incidents", len(current))
c[1].metric("Critical open", sum(i["severity"] == "Critical" for i in current.values()))
c[2].metric("Runs inspected", len(data["pipeline_runs"]))

tabs = st.tabs(["Incidents", "Investigate and recover", "Pipeline runs", "Audit trail"])
with tabs[0]:
    st.dataframe(pd.DataFrame([{
        "rank": n + 1, "incident": k, "title": i["title"], "severity": i["severity"], "status": status(k),
        "run": i["run_id"], "pipeline": i["pipeline"], "stage": i["stage"], "score": i["score"],
        "value at risk": i["impact"].get("value_at_risk", 0),
        "metrics at risk": ", ".join(i["impact"]["metrics_at_risk"])}
        for n, (k, i) in enumerate(baseline.items())]), hide_index=True, width="stretch")
    top = next(iter(baseline.values()))
    st.caption(f"Score = severity + records + value + pipeline criticality. {top['incident_id']} ranks first: {top['score_parts']}")

with tabs[1]:
    iid = st.selectbox("Incident", list(baseline), format_func=lambda k: f"{k} - {baseline[k]['title']}", key="incident")
    inc = current.get(iid, baseline[iid])
    st.subheader(f"{inc['severity']}: {inc['title']} ({status(iid)})")
    st.write(f"Rule `{inc['rule']}`: {SEVERITY_DOC[inc['rule']]}")
    left, right = st.columns(2)
    with left:
        st.markdown("**Evidence**")
        for ref, text in inc["evidence"].items():
            st.text(f"{ref}  {text}")
    with right:
        st.markdown("**Business impact (computed)**")
        st.json(inc["impact"])
        with st.expander("Rule metrics"):
            st.json(inc["metrics"])

    st.markdown("**Root-cause analysis**")
    key = (iid, ai_on, inc["residual"])
    cache = st.session_state.setdefault("diag", {})
    if key not in cache:
        cache[key] = ai.diagnose(inc, enabled=ai_on)
    d = cache[key]
    st.caption(d["mode"])
    st.json({k: v for k, v in d.items() if k != "mode"})
    if d["rejected_actions"]:
        st.warning(f"Rejected AI proposals (not on allow-list): {d['rejected_actions']}")

    st.markdown("**Recovery plan**")
    st.dataframe(pd.DataFrame(planner.plan(inc)), hide_index=True, width="stretch")
    if iid in current and inc["action"]:
        ok = st.checkbox("I reviewed the evidence and approve this simulated action", key=f"ok-{iid}")
        if st.button(f"Run simulation: {inc['action']}"):
            done, msg, card = staging.execute(iid, inc["action"], approver, ok)
            st.session_state.flash = f"{iid}: {msg}" if done else f"Rejected: {msg}"
            st.session_state.setdefault("cards", {})[iid] = card
            st.rerun()
    card = st.session_state.get("cards", {}).get(iid)
    if card:
        st.markdown(f"**Verification: {card['status']}**")
        st.table(pd.DataFrame({"before": card["before"], "after": card["after"]}))
    st.markdown("**Policy check**")
    if st.button("Try a proposal to overwrite payment amounts"):
        _, msg, _ = staging.execute(iid, "overwrite_payment_amounts", approver, True)
        st.error(f"Rejected: {msg}")

with tabs[2]:
    st.dataframe(run_view(data), hide_index=True, width="stretch")
    run = st.selectbox("Task detail", data["pipeline_runs"].run_id)
    st.dataframe(data["pipeline_tasks"].query("run_id == @run"), hide_index=True, width="stretch")
    st.dataframe(data["pipeline_logs"].query("run_id == @run"), hide_index=True, width="stretch")

with tabs[3]:
    st.dataframe(staging.audit(), hide_index=True, width="stretch")
