"""Trigger the DataGuard Airflow DAG through the REST API and wait for completion (CI host script)."""
import json
import os
from pathlib import Path
import time

import requests

BASE = os.getenv("AIRFLOW_URL", "http://127.0.0.1:18081").rstrip("/")
AUTH = (os.getenv("AIRFLOW_ADMIN_USER", "admin"), os.getenv("AIRFLOW_ADMIN_PASSWORD", "dataguard-admin-2026"))
DAG_ID = "dataguard_quality_pipeline"
EVIDENCE = Path(os.getenv("EVIDENCE_DIR", "evidence"))


def wait_for_dag(timeout=360):
    deadline = time.monotonic() + timeout
    url = f"{BASE}/api/v1/dags/{DAG_ID}"
    last = None
    while time.monotonic() < deadline:
        try:
            response = requests.get(url, auth=AUTH, timeout=10)
            last = response.status_code
            if response.status_code == 200 and response.json().get("is_paused") is False:
                return
            if response.status_code == 401:
                last = f"401 {response.text[:200]}"
        except requests.RequestException as exc:
            last = str(exc)
        time.sleep(3)
    raise SystemExit(f"DAG {DAG_ID} not ready at {BASE}: {last}")


def main():
    wait_for_dag()
    trigger_url = f"{BASE}/api/v1/dags/{DAG_ID}/dagRuns"
    response = requests.post(trigger_url, auth=AUTH, json={"conf": {}}, timeout=30)
    if response.status_code not in (200, 201):
        raise SystemExit(f"Trigger failed: {response.status_code} {response.text[:500]}")
    run_id = response.json()["dag_run_id"]
    print(f"triggered {run_id}", flush=True)
    started = time.monotonic()
    state = None
    deadline = started + 600
    while time.monotonic() < deadline:
        status = requests.get(f"{trigger_url}/{run_id}", auth=AUTH, timeout=15).json()
        state = status.get("state")
        if state in ("success", "failed"):
            break
        time.sleep(3)
    duration = round(time.monotonic() - started, 2)
    tasks = requests.get(f"{trigger_url}/{run_id}/taskInstances", auth=AUTH, timeout=30).json()
    task_summary = [{
        "task_id": task.get("task_id"), "state": task.get("state"),
        "try_number": task.get("try_number"), "start_date": task.get("start_date"),
        "end_date": task.get("end_date"),
    } for task in tasks.get("task_instances", [])]
    record = {
        "dag_id": DAG_ID, "dag_run_id": run_id, "state": state, "duration_seconds": duration,
        "tasks": task_summary, "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    (EVIDENCE / "airflow_run.json").write_text(json.dumps(record, indent=2), encoding="utf-8")
    print(json.dumps({"state": state, "duration_seconds": duration,
                      "tasks": [(t["task_id"], t["state"], t["try_number"]) for t in task_summary]}, indent=1))
    if state != "success":
        for task in tasks.get("task_instances", []):
            if task.get("state") == "failed":
                log = requests.get(
                    f"{trigger_url}/{run_id}/taskInstances/{task['task_id']}/logs/1",
                    auth=AUTH, timeout=30,
                )
                text = log.text
                (EVIDENCE / f"failed_task_{task['task_id']}.log").write_text(text, encoding="utf-8")
                print(f"--- failed task {task['task_id']} log (filtered) ---")
                lines = text.splitlines()
                important = [line for line in lines if any(token in line for token in (
                    "ERROR", "RuntimeError", "Exception", "Great Expectations", "Traceback"))]
                for line in important[-60:]:
                    print(line[:500])
                print("--- last 60 lines ---")
                for line in lines[-60:]:
                    print(line[:500])
        raise SystemExit(f"Airflow run {run_id} finished with state={state}")


if __name__ == "__main__":
    main()
