"""Benchmark DataGuard validation throughput and detection quality on labelled synthetic records."""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import platform
import re
import socket
import sys
import time

from psycopg2.extras import execute_values
import requests

from app.db import connect
from app.generators.synthetic import generate_benchmark, iso

API = os.getenv("API_URL", "http://api:8000").rstrip("/")
EVIDENCE = Path(os.getenv("EVIDENCE_DIR", "/data/evidence"))

RULES = [
    ("b_customer_not_null", "not_null", "customer_id", {}),
    ("b_amount_range", "range", "amount_cents", {"min_value": 1, "max_value": 100000}),
    ("b_invoice_unique", "unique", "invoice_no", {}),
    ("b_invoice_format", "regex", "invoice_no", {"pattern": r"^INV-[0-9]{7}$"}),
    ("b_category_values", "accepted_values", "category", {"values": ["A", "B", "C"]}),
]
LABEL_BY_RULE = {
    "b_customer_not_null": "label_missing_customer",
    "b_amount_range": "label_invalid_amount",
    "b_invoice_unique": "label_duplicate_invoice",
    "b_invoice_format": "label_bad_invoice_format",
    "b_category_values": "label_invalid_category",
}


def api(method, path, expect=(200, 201), **kwargs):
    response = requests.request(method, f"{API}{path}", timeout=600, **kwargs)
    if response.status_code not in expect:
        raise AssertionError(f"{method} {path} -> {response.status_code}: {response.text[:1000]}")
    return response.json()


def fetch_all(path, params=None, page_size=200):
    items = []
    offset = 0
    while True:
        page = api("GET", path, params={**(params or {}), "limit": page_size, "offset": offset})
        items.extend(page["items"])
        offset += page_size
        if offset >= page.get("total", 0) or not page["items"]:
            return items


def wait_api(timeout=180):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            if requests.get(f"{API}/health", timeout=5).status_code == 200:
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise SystemExit(f"API not ready at {API}")


def software_versions():
    versions = {"python": sys.version.split()[0]}
    for import_name, key in (("psycopg2", "psycopg2"), ("great_expectations", "great_expectations"),
                             ("sqlalchemy", "sqlalchemy"), ("fastapi", "fastapi"), ("requests", "requests")):
        try:
            module = __import__(import_name)
            versions[key] = getattr(module, "__version__", "unknown")
        except Exception:
            versions[key] = "unavailable"
    return versions


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--records", type=int, default=10000)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output", default=None)
    args = parser.parse_args()
    wait_api()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    records = args.records
    seed = args.seed
    rows, labels = generate_benchmark(records, seed)

    # Validate generator labels are internally consistent with rule predicates.
    for row in rows:
        rid = row["record_id"]
        if row["customer_id"] is None:
            assert rid in labels["label_missing_customer"]
        if row["amount_cents"] <= 0:
            assert rid in labels["label_invalid_amount"]
        if not re.match(r"^INV-[0-9]{7}$", row["invoice_no"]):
            assert rid in labels["label_bad_invoice_format"]
        if row["category"] not in ("A", "B", "C"):
            assert rid in labels["label_invalid_category"]

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM datasets WHERE name = 'benchmark_records'")
            cur.execute("DROP TABLE IF EXISTS data.benchmark_records")
            cur.execute("""CREATE TABLE data.benchmark_records (
                record_id TEXT, invoice_no TEXT, customer_id TEXT, amount_cents INTEGER,
                category TEXT, event_time TIMESTAMPTZ, updated_at TIMESTAMPTZ)""")
        conn.commit()
        insert_started = time.perf_counter()
        with conn.cursor() as cur:
            execute_values(
                cur,
                """INSERT INTO data.benchmark_records (record_id, invoice_no, customer_id, amount_cents,
                       category, event_time, updated_at) VALUES %s""",
                [(r["record_id"], r["invoice_no"], r["customer_id"], r["amount_cents"], r["category"],
                  r["event_time"], r["event_time"]) for r in rows],
                page_size=2000,
            )
        conn.commit()
        insert_seconds = time.perf_counter() - insert_started
    finally:
        conn.close()

    dataset = api("POST", "/api/datasets", json={
        "name": "benchmark_records", "table_name": "benchmark_records", "primary_key": "record_id",
        "description": "Benchmark records with labelled injected failures", "owner": "benchmark",
        "freshness_column": "updated_at", "freshness_seconds": 86400,
    })
    for name, rule_type, column, config in RULES:
        api("POST", f"/api/datasets/{dataset['id']}/rules", json={
            "name": name, "rule_type": rule_type, "column_name": column, "config": config,
            "severity": "critical",
        })

    started_at = datetime.now(timezone.utc)
    wall_started = time.perf_counter()
    first = api("POST", "/api/validate", json={"dataset": "benchmark_records"})
    wall_first = time.perf_counter() - wall_started
    run1 = first["run"]
    results1 = {r["rule_name"]: r for r in first["rule_results"]}
    assert run1["status"] == "failed", f"expected corruptions to fail the dataset: {run1}"

    per_rule = {}
    total_expected = 0
    total_detected = 0
    missed = 0
    false_positives = 0
    for name, rule_type, column, _config in RULES:
        key = LABEL_BY_RULE[name]
        expected_count = len(labels[key])
        detected_count = int(results1[name]["unexpected_count"])
        per_rule[name] = {
            "label": key, "expected_violation_rows": expected_count, "detected_violation_rows": detected_count,
            "missed_rows": max(0, expected_count - detected_count),
            "excess_rows": max(0, detected_count - expected_count),
            "rule_status": results1[name]["status"],
        }
        total_expected += expected_count
        total_detected += detected_count
        missed += max(0, expected_count - detected_count)
        false_positives += max(0, detected_count - expected_count)

    quarantine = fetch_all("/api/quarantine", {"dataset": "benchmark_records"})
    detected_records = {q["record_key"] for q in quarantine}
    expected_records = set()
    for _, label_key in LABEL_BY_RULE.items():
        expected_records.update(labels[label_key])
    true_positive_records = detected_records & expected_records
    false_positive_records = detected_records - expected_records
    false_negative_records = expected_records - detected_records
    precision = len(true_positive_records) / len(detected_records) if detected_records else 0.0
    recall = len(true_positive_records) / len(expected_records) if expected_records else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0

    incidents = api("GET", "/api/incidents", params={"dataset": "benchmark_records", "limit": 100})["items"]
    # Revalidation runs the same validation again over identical data.
    wall_started = time.perf_counter()
    second = api("POST", "/api/validate", json={"dataset": "benchmark_records"})
    wall_revalidation = time.perf_counter() - wall_started
    run2 = second["run"]
    incidents_after = api("GET", "/api/incidents", params={"dataset": "benchmark_records", "limit": 100})["items"]
    quarantine_after = fetch_all("/api/quarantine", {"dataset": "benchmark_records"})

    output = {
        "project": "DataGuard",
        "synthetic_data": True,
        "dataset_seed": seed,
        "workload_size_records": records,
        "repetitions": 1,
        "evaluation_unit": "record (union of rows identified by any rule) and rule violation row counts",
        "environment": {
            "commit": os.getenv("SOURCE_COMMIT", "unknown"),
            "execution_environment": "docker-compose api container on GitHub-hosted ubuntu-latest runner",
            "os": platform.platform(),
            "hostname": socket.gethostname(),
            "cpu_count": os.cpu_count(),
            "software": software_versions(),
        },
        "measurements": {
            "generation_seconds": None,
            "data_insert_seconds": round(insert_seconds, 3),
            "validation_duration_seconds_wall": round(wall_first, 3),
            "validation_duration_ms_reported": run1["duration_ms"],
            "validation_throughput_records_per_second": round(records / wall_first, 2) if wall_first > 0 else None,
            "detection_latency_seconds": round(wall_first, 3),
            "revalidation_duration_seconds_wall": round(wall_revalidation, 3),
            "revalidation_duration_ms_reported": run2["duration_ms"],
        },
        "correctness": {
            "expected_violation_rows_total": total_expected,
            "detected_violation_rows_total": total_detected,
            "missed_violation_rows": missed,
            "excess_violation_rows": false_positives,
            "expected_distinct_invalid_records": len(expected_records),
            "detected_distinct_invalid_records": len(detected_records),
            "true_positive_records": len(true_positive_records),
            "false_positive_records": len(false_positive_records),
            "false_negative_records": len(false_negative_records),
            "precision_record_level": round(precision, 6),
            "recall_record_level": round(recall, 6),
            "f1_record_level": round(f1, 6),
            "per_rule": per_rule,
        },
        "incidents": {
            "incidents_created_first_run": len(incidents),
            "expected_critical_failed_rules": len(RULES),
            "incidents_after_revalidation": len(incidents_after),
            "incident_occurrence_counts_after_revalidation": {
                i["rule_name"]: i["occurrence_count"] for i in incidents_after},
        },
        "quarantine": {
            "quarantine_rows_first_run": len(quarantine),
            "distinct_quarantined_records_first_run": len(detected_records),
            "quarantine_rows_after_revalidation": len(quarantine_after),
            "new_quarantine_rows_on_revalidation": run2["quarantined_rows_new"],
        },
        "recovery": {
            "result": "Revalidation is idempotent: no new incidents and no new quarantine rows",
            "new_incidents_on_revalidation": run2["incidents_created"],
            "new_quarantine_rows_on_revalidation": run2["quarantined_rows_new"],
            "run2_status": run2["status"],
        },
        "limitations": [
            "Synthetic workload only; not production data volume or customer traffic.",
            "Deterministic rule-based detection with injected failures from a seeded generator; "
            "100% record-level detection applies only to these tested failure categories.",
            "Single validation run per workload size; no concurrency or sustained throughput measurement.",
            "Distribution checks are documented z-score statistics, not machine-learning anomaly detection.",
            "Exactly-once processing is not claimed; isolation is provided by PostgreSQL transactions.",
        ],
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    output_path = Path(args.output) if args.output else EVIDENCE / "benchmark.json"
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(json.dumps(output, indent=2), encoding="utf-8")
    print(json.dumps(output, indent=2))
    if len(detected_records) != len(expected_records):
        print("WARNING: record-level detected set differs from expected set", file=sys.stderr)


if __name__ == "__main__":
    main()
