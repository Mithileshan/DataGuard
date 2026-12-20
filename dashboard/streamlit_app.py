"""DataGuard dashboard: reads persisted quality, incident and quarantine data from the DataGuard API."""
import json
import os

import pandas as pd
import requests
import streamlit as st

API_URL = os.getenv("API_URL", "http://api:8000").rstrip("/")
TIMEOUT = 15

st.set_page_config(page_title="DataGuard — Data Quality & Pipeline Observability", layout="wide")


@st.cache_data(ttl=3)
def get_json(path, params=None):
    response = requests.get(f"{API_URL}{path}", params=params, timeout=TIMEOUT)
    response.raise_for_status()
    return response.json()


st.title("DataGuard — Data Quality & Pipeline Observability")
st.caption(
    "All values below are read from the persisted DataGuard FastAPI/PostgreSQL state. "
    "Demo datasets are seeded synthetic data; notifications are simulated local records."
)

try:
    report = get_json("/api/quality/report")
    runs = get_json("/api/runs", {"limit": 10})
    incidents = get_json("/api/incidents", {"limit": 25})
    quarantine = get_json("/api/quarantine", {"limit": 25})
    notifications = get_json("/api/notifications", {"limit": 10})
except Exception as exc:
    st.error(f"DataGuard API is not reachable at {API_URL}: {exc}")
    st.stop()

summary = report["summary"]
healthy = sum(1 for d in report["datasets"] if d["healthy"])
cols = st.columns(5)
cols[0].metric("Datasets monitored", summary["datasets"])
cols[1].metric("Healthy datasets", healthy)
cols[2].metric("Open incidents", summary["open_incidents"])
cols[3].metric("Quarantined records", summary["quarantined_records"])
cols[4].metric("Critical rule failures (latest runs)", summary["critical_rule_failures_latest_run"])
st.info(f"Score calculation: {report['score_method']}")

st.subheader("Dataset health")
health_rows = [{
    "dataset": d["name"], "healthy": d["healthy"], "latest_status": d["latest_status"],
    "quality_score": d["quality_score"], "critical_failures": ", ".join(d["critical_failures"]) or "-",
    "open_incidents": d["open_incidents"], "quarantined_records": d["quarantined_records"],
    "records_processed": d["records_processed"], "records_rejected": d["records_rejected"],
    "last_evaluated_at": d["last_evaluated_at"],
} for d in report["datasets"]]
st.dataframe(pd.DataFrame(health_rows), height=320, use_container_width=True)

st.subheader("Overall data quality (latest score per dataset, informational)")
score_df = pd.DataFrame([
    {"dataset": d["name"], "quality_score": d["quality_score"] or 0.0} for d in report["datasets"]
]).set_index("dataset")
st.bar_chart(score_df, height=260)

st.subheader("Recent validation runs")
run_rows = pd.DataFrame([{
    "run_id": r["run_id"], "dataset": r["dataset"], "status": r["status"],
    "quality_score": r["quality_score"], "records_processed": r["records_processed"],
    "records_rejected": r["records_rejected"], "duration_ms": r["duration_ms"],
    "finished_at": r["finished_at"],
} for r in runs["items"]])
st.dataframe(run_rows, height=280, use_container_width=True)

if runs["items"]:
    selected = st.selectbox("Inspect rule results for run", [r["run_id"] for r in runs["items"]])
    detail = get_json(f"/api/runs/{selected}")
    rules_df = pd.DataFrame([{
        "rule_name": r["rule_name"], "rule_type": r["rule_type"], "column": r["column_name"],
        "severity": r["severity"], "status": r["status"], "unexpected_count": r["unexpected_count"],
        "rule_version": r["rule_version"], "observed_value": json.dumps(r["observed_value"])[:120],
        "duration_ms": r["duration_ms"],
    } for r in detail["rule_results"]])
    st.dataframe(rules_df, height=300, use_container_width=True)

st.subheader("Freshness observations (recent runs)")
fresh_rows = []
for r in runs["items"]:
    detail = get_json(f"/api/runs/{r['run_id']}")
    for rule in detail["rule_results"]:
        if rule["rule_type"] == "freshness":
            observed = rule["observed_value"] or {}
            fresh_rows.append({
                "run_id": r["run_id"], "dataset": r["dataset"], "column": rule["column_name"],
                "status": rule["status"], "age_seconds": observed.get("age_seconds"),
                "max_age_seconds": observed.get("max_age_seconds"),
            })
if fresh_rows:
    st.dataframe(pd.DataFrame(fresh_rows), height=220, use_container_width=True)
else:
    st.write("No freshness rule results in recent runs.")

st.subheader("Incidents")
incident_rows = pd.DataFrame([{
    "id": i["id"], "dataset": i["dataset"], "rule_name": i["rule_name"],
    "severity": i["severity"], "status": i["status"], "occurrence_count": i["occurrence_count"],
    "first_detected_at": i["first_detected_at"], "last_detected_at": i["last_detected_at"],
    "acknowledged_by": i["acknowledged_by"], "resolution_note": i["resolution_note"],
} for i in incidents["items"]])
st.dataframe(incident_rows, height=280, use_container_width=True)

st.subheader("Quarantined records")
quarantine_rows = pd.DataFrame([{
    "id": q["id"], "dataset": q["dataset"], "rule_name": q["rule_name"], "record_key": q["record_key"],
    "reason": q["reason"], "rule_version": q["rule_version"], "status": q["status"],
    "created_at": q["created_at"], "revalidation_run_id": q["revalidation_run_id"],
} for q in quarantine["items"]])
st.dataframe(quarantine_rows, height=260, use_container_width=True)
if quarantine["items"]:
    with st.expander("Inspect a quarantined record payload"):
        sample = quarantine["items"][0]
        st.json({"record_key": sample["record_key"], "reason": sample["reason"],
                 "source_metadata": sample["source_metadata"], "record": sample["record"]})

st.subheader("Simulated notifications")
st.caption("Notification delivery is simulated locally in PostgreSQL; no external messages are sent.")
st.dataframe(pd.DataFrame([{
    "id": n["id"], "incident_id": n["incident_id"], "channel": n["channel"], "target": n["target"],
    "simulated": n["simulated"], "message": n["message"], "created_at": n["created_at"],
} for n in notifications["items"]]), height=200, use_container_width=True)
