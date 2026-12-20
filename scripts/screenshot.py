"""Capture real DataGuard dashboard, Grafana dashboard and Airflow DAG screenshots (CI host script)."""
import os
from pathlib import Path
import time
import urllib.request

from playwright.sync_api import sync_playwright

DASHBOARD_URL = os.getenv("DASHBOARD_URL", "http://127.0.0.1:18503")
GRAFANA_URL = os.getenv("GRAFANA_URL", "http://127.0.0.1:13000")
AIRFLOW_URL = os.getenv("AIRFLOW_URL", "http://127.0.0.1:18081")
OUT = Path(os.getenv("SCREENSHOT_DIR", "evidence/screenshots"))


def wait_ready(url, timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=3) as response:
                if response.status == 200:
                    return
        except Exception:
            pass
        time.sleep(2)
    raise RuntimeError(f"Service not ready: {url}")


def main():
    OUT.mkdir(parents=True, exist_ok=True)
    wait_ready(DASHBOARD_URL)
    wait_ready(GRAFANA_URL + "/api/health")
    wait_ready(AIRFLOW_URL + "/health")
    with sync_playwright() as p:
        browser = p.chromium.launch()
        page = browser.new_page(viewport={"width": 1440, "height": 1100})
        page.goto(DASHBOARD_URL, wait_until="networkidle", timeout=90000)
        page.wait_for_timeout(6000)
        page.screenshot(path=str(OUT / "dataguard_dashboard.png"), full_page=True)
        print("saved dataguard dashboard screenshot", flush=True)

        page.goto(DASHBOARD_URL, wait_until="domcontentloaded", timeout=90000)
        page.goto(
            GRAFANA_URL + "/d/dataguard-overview/dataguard-quality-and-pipeline-observability"
            "?orgId=1&from=now-30m&to=now&refresh=5s&kiosk",
            wait_until="networkidle", timeout=90000,
        )
        page.wait_for_timeout(9000)
        page.screenshot(path=str(OUT / "grafana_dashboard.png"), full_page=True)
        print("saved grafana screenshot", flush=True)

        page.goto(AIRFLOW_URL + "/login/", wait_until="networkidle", timeout=90000)
        page.fill("#username", os.getenv("AIRFLOW_ADMIN_USER", "admin"))
        page.fill("#password", os.getenv("AIRFLOW_ADMIN_PASSWORD", "dataguard-admin-2026"))
        page.click("input[type=submit], button[type=submit]")
        page.wait_for_load_state("networkidle", timeout=90000)
        page.wait_for_timeout(3000)
        page.goto(AIRFLOW_URL + "/dags/dataguard_quality_pipeline/grid",
                  wait_until="networkidle", timeout=90000)
        page.wait_for_timeout(5000)
        page.screenshot(path=str(OUT / "airflow_dag_runs.png"), full_page=True)
        print("saved airflow screenshot", flush=True)
        browser.close()


if __name__ == "__main__":
    main()
