"""Real Airflow DAG that triggers DataGuard validation runs and records incident dispatch."""
from datetime import datetime, timedelta
import json
import os
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
import requests

API_URL = os.getenv("DATAGUARD_API_URL", "http://api:8000").rstrip("/")
EVIDENCE_DIR = Path(os.getenv("EVIDENCE_DIR", "/opt/airflow/evidence"))
DATASETS = [d.strip() for d in os.getenv(
    "DATAGUARD_DAG_DATASETS", "customers,products,orders,payments,events").split(",") if d.strip()]


def validate_dataset_task(dataset, **context):
    response = requests.post(f"{API_URL}/api/validate", json={"dataset": dataset,
                              "triggered_by": "airflow"}, timeout=300)
    response.raise_for_status()
    payload = response.json()
    run = payload["run"]
    if run["status"] == "error":
        raise RuntimeError(f"Validation errored for {dataset}: {run.get('errors')}")
    summary = {
        "dataset": dataset, "run_id": run["run_id"], "status": run["status"],
        "quality_score": run["quality_score"], "records_processed": run["records_processed"],
        "records_rejected": run["records_rejected"], "critical_failures": run["critical_failures"],
        "warnings": run["warnings"], "incidents_created": run["incidents_created"],
        "incidents_auto_resolved": run["incidents_auto_resolved"],
    }
    print(json.dumps(summary))
    return summary


def dispatch_notifications_task(**context):
    incidents = requests.get(f"{API_URL}/api/incidents",
                             params={"status": "open", "limit": 100}, timeout=60)
    incidents.raise_for_status()
    notifications = requests.get(f"{API_URL}/api/notifications", params={"limit": 20}, timeout=60)
    notifications.raise_for_status()
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    report = {
        "channel": "local-simulated (database notifications table; no external messages sent)",
        "open_incidents": incidents.json()["items"],
        "recent_notifications": notifications.json()["items"],
        "dispatched_at": datetime.utcnow().isoformat() + "Z",
        "airflow_run_context": {
            "dag_run_id": context.get("dag_run").run_id if context.get("dag_run") else None,
        },
    }
    (EVIDENCE_DIR / "incident_notification_dispatch.json").write_text(
        json.dumps(report, indent=2), encoding="utf-8")
    return {"open_incidents": len(report["open_incidents"]),
            "notifications_available": len(report["recent_notifications"])}


with DAG(
    dag_id="dataguard_quality_pipeline",
    description="Run DataGuard quality validations across monitored datasets and dispatch incidents",
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-reliability",
        "retries": 1,
        "retry_delay": timedelta(seconds=5),
    },
    tags=["data-quality", "dataguard"],
) as dag:
    validation_tasks = []
    for dataset_name in DATASETS:
        task = PythonOperator(
            task_id=f"validate_{dataset_name}",
            python_callable=validate_dataset_task,
            op_kwargs={"dataset": dataset_name},
        )
        validation_tasks.append(task)
    dispatch = PythonOperator(
        task_id="dispatch_incident_notifications",
        python_callable=dispatch_notifications_task,
    )
    validation_tasks >> dispatch
