"""Verify that DataGuard data persisted across an API container restart (CI host script)."""
import json
import os
from pathlib import Path
import sys
import time

import requests

API = os.getenv("API_URL", "http://127.0.0.1:18000").rstrip("/")
EVIDENCE = Path(os.getenv("EVIDENCE_DIR", "evidence"))


def wait_api(timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if requests.get(f"{API}/health", timeout=5).status_code == 200:
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise SystemExit(f"API not healthy after restart: {API}")


def main():
    wait_api()
    acceptance = json.loads((EVIDENCE / "acceptance.json").read_text(encoding="utf-8"))
    checks = {}
    run = requests.get(f"{API}/api/runs/{acceptance['sample_run_id']}", timeout=30)
    checks["sample_run_persisted"] = run.status_code == 200
    incident = requests.get(f"{API}/api/incidents/{acceptance['sample_incident_id']}", timeout=30)
    checks["sample_incident_persisted"] = incident.status_code == 200
    quarantine = requests.get(
        f"{API}/api/quarantine", params={"dataset": "acceptance_recover", "limit": 200}, timeout=30).json()
    checks["sample_quarantine_persisted"] = any(
        q["id"] == acceptance["sample_quarantine_id"] for q in quarantine["items"])
    datasets = requests.get(f"{API}/api/datasets", params={"limit": 200}, timeout=30).json()
    checks["dataset_count_unchanged"] = datasets["total"] == acceptance["datasets_total"]
    runs = requests.get(f"{API}/api/runs", params={"limit": 1}, timeout=30).json()
    checks["runs_not_lost"] = runs["total"] >= acceptance["runs_total"]
    incidents = requests.get(f"{API}/api/incidents", params={"limit": 1}, timeout=30).json()
    checks["incidents_not_lost"] = incidents["total"] >= acceptance["incidents_total"]
    quarantine_all = requests.get(f"{API}/api/quarantine", params={"limit": 1}, timeout=30).json()
    checks["quarantine_not_lost"] = quarantine_all["total"] >= acceptance["quarantine_total"]
    notifications = requests.get(f"{API}/api/notifications", params={"limit": 1}, timeout=30).json()
    checks["notifications_persisted"] = len(notifications.get("items", [])) > 0
    result = {
        "passed": all(checks.values()), "checks": checks,
        "post_restart": {"datasets": datasets["total"], "runs": runs["total"],
                         "incidents": incidents["total"], "quarantine": quarantine_all["total"]},
        "pre_restart": {"datasets": acceptance["datasets_total"], "runs": acceptance["runs_total"],
                        "incidents": acceptance["incidents_total"], "quarantine": acceptance["quarantine_total"]},
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    (EVIDENCE / "persistence.json").write_text(json.dumps(result, indent=2), encoding="utf-8")
    print(json.dumps(result, indent=2))
    if not result["passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
