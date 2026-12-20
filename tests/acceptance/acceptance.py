"""End-to-end acceptance verification for DataGuard against real PostgreSQL + Great Expectations + API."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import random
import time

import requests

from app.db import connect
from app.generators.synthetic import generate_acceptance_records, iso

API = os.getenv("API_URL", "http://api:8000").rstrip("/")
EVIDENCE = Path(os.getenv("EVIDENCE_DIR", "/data/evidence"))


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


def api(method, path, expect=(200, 201), **kwargs):
    response = requests.request(method, f"{API}{path}", timeout=180, **kwargs)
    if response.status_code not in expect:
        raise AssertionError(f"{method} {path} -> {response.status_code}: {response.text[:1000]}")
    return response.json()


def ensure(condition, message):
    if not condition:
        raise AssertionError(message)


def validate(dataset):
    return api("POST", "/api/validate", json={"dataset": dataset})


def rule_map(result):
    return {r["rule_name"]: r for r in result["rule_results"]}


def open_incidents(dataset):
    return api("GET", "/api/incidents", params={"dataset": dataset, "status": "open", "limit": 100})["items"]


def all_incidents(dataset):
    return api("GET", "/api/incidents", params={"dataset": dataset, "limit": 100})["items"]


def add_rule(dataset_id, name, rule_type, column=None, config=None, severity="critical"):
    payload = {"name": name, "rule_type": rule_type, "severity": severity, "config": config or {}}
    if column is not None:
        payload["column_name"] = column
    return api("POST", f"/api/datasets/{dataset_id}/rules", json=payload)


def setup_database():
    now = datetime.now(timezone.utc).replace(microsecond=0)
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM datasets WHERE name LIKE 'acceptance_%' OR name = 'benchmark_records'")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_healthy")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_records")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_stale")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_distribution")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_warning")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_recover")
            cur.execute("DROP TABLE IF EXISTS data.acceptance_customers")
            cur.execute("""CREATE TABLE data.acceptance_customers (
                customer_id TEXT PRIMARY KEY, name TEXT, email TEXT, region TEXT, updated_at TIMESTAMPTZ)""")
            cur.executemany(
                "INSERT INTO data.acceptance_customers VALUES (%s,%s,%s,%s,%s)",
                [(f"c{i:03d}", f"Customer {i}", f"c{i:03d}@example.test", "North",
                  now - timedelta(minutes=5)) for i in range(1, 31)],
            )
            cur.execute("""CREATE TABLE data.acceptance_healthy (
                id TEXT PRIMARY KEY, amount_cents INTEGER, updated_at TIMESTAMPTZ)""")
            cur.executemany(
                "INSERT INTO data.acceptance_healthy VALUES (%s,%s,%s)",
                [(f"h{i}", 100 * i, now - timedelta(minutes=2)) for i in range(1, 6)],
            )
            cur.execute("""CREATE TABLE data.acceptance_records (
                record_id TEXT, customer_id TEXT, amount_cents INTEGER, category TEXT,
                event_time TIMESTAMPTZ, invoice_no TEXT, ref_code TEXT, schema_version INTEGER,
                updated_at TIMESTAMPTZ)""")
            rows = generate_acceptance_records()
            for row in rows:
                cur.execute(
                    """INSERT INTO data.acceptance_records (record_id, customer_id, amount_cents, category,
                           event_time, invoice_no, ref_code, schema_version, updated_at)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (row["record_id"], row["customer_id"], row["amount_cents"], row["category"],
                     row["event_time"], row["invoice_no"], row["ref_code"], row["schema_version"], iso(now)),
                )
            # Duplicate primary key value (table has no DB primary key constraint, like a landing table).
            cur.execute(
                """INSERT INTO data.acceptance_records (record_id, customer_id, amount_cents, category,
                       event_time, invoice_no, ref_code, schema_version, updated_at)
                   VALUES ('a001','c001',250,'A',%s,'AC-9999','REF-9999',1,%s)""",
                (iso(now), iso(now)),
            )
            cur.execute("""CREATE TABLE data.acceptance_stale (
                id TEXT PRIMARY KEY, updated_at TIMESTAMPTZ)""")
            cur.execute("INSERT INTO data.acceptance_stale VALUES ('s1', %s)", (now - timedelta(days=3),))
            cur.execute("""CREATE TABLE data.acceptance_distribution (
                record_id TEXT PRIMARY KEY, amount_cents INTEGER, updated_at TIMESTAMPTZ)""")
            values = [500 + ((i % 11) - 5) * 10 for i in range(100)]
            cur.executemany(
                "INSERT INTO data.acceptance_distribution VALUES (%s,%s,%s)",
                [(f"d{i:04d}", value, now - timedelta(minutes=3)) for i, value in enumerate(values)],
            )
            cur.execute("""CREATE TABLE data.acceptance_warning (
                record_id TEXT PRIMARY KEY, category TEXT, updated_at TIMESTAMPTZ)""")
            wrows = [(f"w{i:03d}", "BAD" if i >= 18 else ["A", "B"][i % 2], now - timedelta(minutes=4))
                     for i in range(1, 21)]
            cur.executemany("INSERT INTO data.acceptance_warning VALUES (%s,%s,%s)", wrows)
            cur.execute("""CREATE TABLE data.acceptance_recover (
                id TEXT PRIMARY KEY, amount_cents INTEGER, updated_at TIMESTAMPTZ)""")
            cur.executemany(
                "INSERT INTO data.acceptance_recover VALUES (%s,%s,%s)",
                [(f"g{i}", i * 100, now - timedelta(minutes=1)) for i in range(1, 11)]
                + [("bad1", -10, now - timedelta(minutes=1))],
            )
        conn.commit()
    finally:
        conn.close()
    return values


def scenario_healthy_schema_change(checks):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    dataset = api("POST", "/api/datasets", json={
        "name": "acceptance_healthy", "table_name": "acceptance_healthy", "primary_key": "id",
        "description": "Healthy dataset and schema-change scenario", "owner": "qa",
        "freshness_column": "updated_at", "freshness_seconds": 3600,
        "expected_columns": ["id", "amount_cents", "updated_at"],
    })
    did = dataset["id"]
    add_rule(did, "h_not_null", "not_null", "id")
    add_rule(did, "h_range", "range", "amount_cents", {"min_value": 1, "max_value": 1000})
    add_rule(did, "h_schema", "schema_columns", config={"columns": ["id", "amount_cents", "updated_at"]})
    add_rule(did, "h_row_count", "row_count", config={"min_value": 1, "max_value": 100})
    add_rule(did, "h_freshness", "freshness", "updated_at", {"max_age_seconds": 3600})
    run = validate("acceptance_healthy")["run"]
    ensure(run["status"] == "passed", f"healthy dataset should pass: {run}")
    ensure(run["quality_score"] == 100.0, f"healthy score: {run['quality_score']}")
    checks["healthy_dataset_passes"] = True

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("ALTER TABLE data.acceptance_healthy ADD COLUMN extra_col TEXT")
        conn.commit()
    finally:
        conn.close()
    result = validate("acceptance_healthy")
    ensure(result["run"]["status"] == "failed", "schema change should fail validation")
    rules = rule_map(result)
    ensure(rules["h_schema"]["status"] == "failed", f"schema rule: {rules['h_schema']}")
    incidents = open_incidents("acceptance_healthy")
    ensure(len(incidents) == 1 and incidents[0]["rule_name"] == "h_schema",
           f"schema change incident: {incidents}")
    checks["schema_change_detected"] = True

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("ALTER TABLE data.acceptance_healthy DROP COLUMN extra_col")
        conn.commit()
    finally:
        conn.close()
    result = validate("acceptance_healthy")
    ensure(result["run"]["status"] == "passed", f"schema restored should pass: {result['run']}")
    ensure(open_incidents("acceptance_healthy") == [], "schema incident should auto-resolve")
    resolved = [i for i in all_incidents("acceptance_healthy") if i["status"] == "resolved"]
    ensure(len(resolved) == 1 and resolved[0]["resolved_at"], f"resolved incidents: {resolved}")
    checks["schema_incident_auto_resolved_on_revalidation"] = True


def scenario_corruption_detection(checks):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    dataset = api("POST", "/api/datasets", json={
        "name": "acceptance_records", "table_name": "acceptance_records", "primary_key": "record_id",
        "description": "Deterministic labelled corruptions", "owner": "qa",
        "freshness_column": "updated_at", "freshness_seconds": 86400,
    })
    did = dataset["id"]
    columns = ["record_id", "customer_id", "amount_cents", "category", "event_time",
               "invoice_no", "ref_code", "schema_version", "updated_at"]
    add_rule(did, "r_pk_not_null", "not_null", "record_id")
    add_rule(did, "r_pk_unique", "unique", "record_id")
    add_rule(did, "r_customer_not_null", "not_null", "customer_id")
    add_rule(did, "r_customer_referential", "referential", "customer_id",
             {"ref_table": "acceptance_customers", "ref_column": "customer_id"})
    add_rule(did, "r_amount_range", "range", "amount_cents", {"min_value": 1, "max_value": 100000})
    add_rule(did, "r_invoice_unique", "unique", "invoice_no")
    add_rule(did, "r_ref_regex", "regex", "ref_code", {"pattern": "^REF-[0-9]{4}$"})
    add_rule(did, "r_category_values", "accepted_values", "category",
             {"values": ["A", "B"]}, severity="warning")
    add_rule(did, "r_schema", "schema_columns", config={"columns": columns})
    add_rule(did, "r_freshness", "freshness", "updated_at", {"max_age_seconds": 86400})
    add_rule(did, "r_row_count", "row_count", config={"min_value": 10, "max_value": 1000})

    result = validate("acceptance_records")
    ensure(result["run"]["status"] == "failed", "corrupted dataset should fail")
    rules = rule_map(result)
    expected_failures = ["r_pk_unique", "r_customer_not_null", "r_customer_referential",
                         "r_amount_range", "r_invoice_unique", "r_ref_regex"]
    for name in expected_failures:
        ensure(rules[name]["status"] == "failed", f"{name} should fail: {rules[name]}")
    ensure(rules["r_category_values"]["status"] == "warning", f"warning rule: {rules['r_category_values']}")
    for name in ("r_pk_not_null", "r_schema", "r_freshness", "r_row_count"):
        ensure(rules[name]["status"] == "passed", f"{name} should pass: {rules[name]}")
    ensure(rules["r_invoice_unique"]["unexpected_count"] == 2,
           f"invoice duplicate unexpected count: {rules['r_invoice_unique']}")
    ensure(rules["r_customer_not_null"]["unexpected_count"] == 1, "missing customer count")
    ensure(rules["r_amount_range"]["unexpected_count"] == 1, "range violation count")
    ensure(rules["r_ref_regex"]["unexpected_count"] == 1, "regex violation count")
    ensure(rules["r_customer_referential"]["unexpected_count"] == 1, "foreign key violation count")
    checks["missing_values_detected"] = True
    checks["duplicate_primary_keys_detected"] = True
    checks["invalid_range_detected"] = True
    checks["invalid_regex_detected"] = True
    checks["broken_foreign_key_detected"] = True
    checks["accepted_values_detected"] = True
    checks["warning_classified_as_warning_not_critical"] = True

    incidents = open_incidents("acceptance_records")
    incident_rules = sorted(i["rule_name"] for i in incidents)
    ensure(len(incidents) == len(expected_failures), f"one incident per critical failed rule: {incident_rules}")
    ensure("r_category_values" not in incident_rules, "warning rule must not create incident")
    ensure(sorted(i["rule_name"] for i in incidents if i["severity"] == "critical") == sorted(expected_failures),
           f"critical incident rules: {incident_rules}")
    checks["critical_failures_trigger_incidents"] = True
    checks["warnings_do_not_create_incidents"] = True

    quarantine = api("GET", "/api/quarantine", params={"dataset": "acceptance_records", "limit": 200})["items"]
    pairs = {(q["rule_name"], q["record_key"]) for q in quarantine}
    expected_pairs = {
        ("r_pk_unique", "a001"),
        ("r_customer_not_null", "bad_missing"),
        ("r_customer_referential", "bad_fk"),
        ("r_amount_range", "bad_range"),
        ("r_invoice_unique", "a001"),
        ("r_invoice_unique", "bad_duplicate"),
        ("r_ref_regex", "bad_format"),
        ("r_category_values", "warn_category"),
    }
    ensure(expected_pairs.issubset(pairs), f"missing quarantine pairs: {expected_pairs - pairs}")
    for item in quarantine:
        ensure(item["rule_version"] >= 1, "rule version attribution missing")
        ensure(item["source_metadata"].get("table") == "data.acceptance_records", "source metadata missing")
    checks["invalid_records_quarantined_with_reasons"] = True
    checks["quarantine_rule_version_and_source_metadata"] = True

    # Schema change on the corrupted dataset: add unexpected column and detect.
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("ALTER TABLE data.acceptance_records ADD COLUMN extra_col TEXT")
        conn.commit()
    finally:
        conn.close()
    schema_run = validate("acceptance_records")["run"]
    ensure(schema_run["status"] == "failed" and "r_schema" in schema_run["critical_failures"],
           f"schema change not detected: {schema_run}")
    schema_incidents = [i for i in open_incidents("acceptance_records") if i["rule_name"] == "r_schema"]
    ensure(len(schema_incidents) == 1, "schema incident missing")
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("ALTER TABLE data.acceptance_records DROP COLUMN extra_col")
        conn.commit()
    finally:
        conn.close()
    checks["schema_change_detected_on_landing_table"] = True

    # Duplicate incident suppression: repeat validation without fixing data.
    before_count = len(all_incidents("acceptance_records"))
    before_incident = [i for i in open_incidents("acceptance_records") if i["rule_name"] == "r_amount_range"][0]
    repeat = validate("acceptance_records")["run"]
    after_incidents = all_incidents("acceptance_records")
    after_incident = [i for i in after_incidents if i["id"] == before_incident["id"]][0]
    ensure(len(after_incidents) == before_count, "duplicate incidents were created")
    ensure(after_incident["occurrence_count"] == before_incident["occurrence_count"] + 1,
           f"occurrence count did not increase: {after_incident}")
    ensure(repeat["incidents_created"] == 0, f"repeat created incidents: {repeat}")
    checks["duplicate_incidents_suppressed"] = True


def scenario_stale_and_incident_lifecycle(checks):
    dataset = api("POST", "/api/datasets", json={
        "name": "acceptance_stale", "table_name": "acceptance_stale", "primary_key": "id",
        "description": "Stale timestamps", "owner": "qa",
        "freshness_column": "updated_at", "freshness_seconds": 3600,
    })
    did = dataset["id"]
    add_rule(did, "s_not_null", "not_null", "id")
    add_rule(did, "s_freshness", "freshness", "updated_at", {"max_age_seconds": 3600})
    add_rule(did, "s_schema", "schema_columns", config={"columns": ["id", "updated_at"]})
    result = validate("acceptance_stale")
    rules = rule_map(result)
    ensure(result["run"]["status"] == "failed", "stale dataset should fail")
    ensure(rules["s_freshness"]["status"] == "failed", "freshness should fail")
    age = rules["s_freshness"]["observed_value"]["age_seconds"]
    ensure(age > 3600, f"stale age not observed: {age}")
    ensure(rules["s_freshness"]["observed_value"]["max_age_seconds"] == 3600, "max age")
    checks["stale_dataset_detected"] = True
    incidents = open_incidents("acceptance_stale")
    ensure(len(incidents) == 1, f"stale incident: {incidents}")
    incident_id = incidents[0]["id"]
    acknowledged = api("POST", f"/api/incidents/{incident_id}/acknowledge", json={"acknowledged_by": "qa-bot"})
    ensure(acknowledged["status"] == "acknowledged" and acknowledged["acknowledged_by"] == "qa-bot",
           f"acknowledge: {acknowledged}")
    resolved = api("POST", f"/api/incidents/{incident_id}/resolve", json={"resolution_note": "Accepted stale data"})
    ensure(resolved["status"] == "resolved" and resolved["resolution_note"] == "Accepted stale data",
           f"resolve: {resolved}")
    revalidation = api("POST", f"/api/incidents/{incident_id}/revalidate")
    ensure(revalidation["validation"]["run"]["status"] == "failed", "stale still fails")
    new_open = open_incidents("acceptance_stale")
    ensure(len(new_open) == 1 and new_open[0]["id"] != incident_id,
           f"controlled revalidation should create new incident: {new_open}")
    ensure(revalidation["incident"]["status"] == "resolved", "old incident remains resolved")
    checks["incident_acknowledge_resolve_revalidate"] = True


def scenario_distribution_and_volume(checks, values):
    dataset = api("POST", "/api/datasets", json={
        "name": "acceptance_distribution", "table_name": "acceptance_distribution", "primary_key": "record_id",
        "description": "Distribution and volume checks", "owner": "qa",
        "freshness_column": "updated_at", "freshness_seconds": 3600,
    })
    did = dataset["id"]
    mean = sum(values) / len(values)
    variance = sum((v - mean) ** 2 for v in values) / (len(values) - 1)
    std = variance ** 0.5
    add_rule(did, "d_not_null", "not_null", "record_id")
    add_rule(did, "d_distribution", "distribution", "amount_cents",
             {"baseline_mean": round(mean, 4), "baseline_std": round(std, 4), "z_threshold": 3, "min_samples": 30},
             severity="warning")
    add_rule(did, "d_row_count", "row_count", config={"min_value": 100, "max_value": 150})
    add_rule(did, "d_freshness", "freshness", "updated_at", {"max_age_seconds": 3600})
    result = validate("acceptance_distribution")
    rules = rule_map(result)
    ensure(result["run"]["status"] == "passed", f"baseline distribution should pass: {rules['d_distribution']}")
    ensure(rules["d_distribution"]["status"] == "passed", "distribution pass")
    ensure(rules["d_distribution"]["observed_value"]["n"] == 100, "distribution sample size")
    checks["distribution_baseline_passes"] = True

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("UPDATE data.acceptance_distribution SET amount_cents = amount_cents + 400")
        conn.commit()
    finally:
        conn.close()
    result = validate("acceptance_distribution")
    rules = rule_map(result)
    ensure(result["run"]["status"] == "warned", f"distribution shift should warn: {result['run']}")
    ensure(rules["d_distribution"]["status"] == "warning", f"distribution warning: {rules['d_distribution']}")
    z = rules["d_distribution"]["observed_value"]["z_score"]
    ensure(z > 3, f"expected z-score above threshold: {z}")
    ensure(open_incidents("acceptance_distribution") == [], "warning must not create incidents")
    checks["distribution_change_detected_as_warning"] = True
    checks["warnings_do_not_create_incidents_distribution"] = True

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.executemany(
                "UPDATE data.acceptance_distribution SET amount_cents=%s WHERE record_id=%s",
                [(value, f"d{i:04d}") for i, value in enumerate(values)],
            )
        conn.commit()
    finally:
        conn.close()
    result = validate("acceptance_distribution")
    ensure(result["run"]["status"] == "passed", f"restored distribution should pass: {result['run']}")

    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DELETE FROM data.acceptance_distribution WHERE record_id >= 'd0080'")
        conn.commit()
    finally:
        conn.close()
    result = validate("acceptance_distribution")
    rules = rule_map(result)
    ensure(result["run"]["status"] == "failed", "volume drop should fail")
    ensure(rules["d_row_count"]["status"] == "failed", f"row count should fail: {rules['d_row_count']}")
    incidents = open_incidents("acceptance_distribution")
    ensure(len(incidents) == 1 and incidents[0]["rule_name"] == "d_row_count", f"volume incident: {incidents}")
    checks["unexpected_volume_change_detected"] = True


def scenario_warning_dataset(checks):
    dataset = api("POST", "/api/datasets", json={
        "name": "acceptance_warning", "table_name": "acceptance_warning", "primary_key": "record_id",
        "description": "Warning-only failures", "owner": "qa",
        "freshness_column": "updated_at", "freshness_seconds": 3600,
    })
    did = dataset["id"]
    add_rule(did, "w_not_null", "not_null", "record_id")
    add_rule(did, "w_category", "accepted_values", "category", {"values": ["A", "B"]}, severity="warning")
    add_rule(did, "w_row_count", "row_count", config={"min_value": 1, "max_value": 100})
    add_rule(did, "w_freshness", "freshness", "updated_at", {"max_age_seconds": 3600})
    result = validate("acceptance_warning")
    run = result["run"]
    rules = rule_map(result)
    ensure(run["status"] == "warned", f"warning dataset run status: {run['status']}")
    ensure(run["quality_score"] == 87.5, f"warning score: {run['quality_score']}")
    ensure(rules["w_category"]["status"] == "warning", f"warning rule status: {rules['w_category']}")
    ensure(run["critical_failures"] == [], f"no critical failures expected: {run['critical_failures']}")
    ensure(all_incidents("acceptance_warning") == [], "warning dataset must have no incidents")
    quarantine = api("GET", "/api/quarantine", params={"dataset": "acceptance_warning", "limit": 100})["items"]
    ensure({q["record_key"] for q in quarantine} == {"w018", "w019", "w020"},
           f"warning quarantine keys: {[q['record_key'] for q in quarantine]}")
    checks["warning_state_does_not_become_critical"] = True
    checks["warning_records_quarantined"] = True


def scenario_recovery_and_replay(checks):
    dataset = api("POST", "/api/datasets", json={
        "name": "acceptance_recover", "table_name": "acceptance_recover", "primary_key": "id",
        "description": "Recovery and replay scenario", "owner": "qa",
        "freshness_column": "updated_at", "freshness_seconds": 3600,
    })
    did = dataset["id"]
    add_rule(did, "rec_not_null", "not_null", "id")
    add_rule(did, "rec_amount_range", "range", "amount_cents", {"min_value": 1, "max_value": 100000})
    add_rule(did, "rec_row_count", "row_count", config={"min_value": 1, "max_value": 100})
    add_rule(did, "rec_freshness", "freshness", "updated_at", {"max_age_seconds": 3600})
    pipeline = api("POST", "/api/pipelines", json={
        "name": "acceptance_recover_pipeline", "dataset_id": did,
        "schedule_seconds": 3600, "freshness_seconds": 3600,
    })
    first = api("POST", "/api/validate", json={"pipeline_id": pipeline["id"]})
    ensure(first["run"]["status"] == "failed", "corrupted recover dataset should fail")
    ensure(first["run"]["pipeline_id"] == pipeline["id"], "pipeline id not recorded")
    ensure(rule_map(first)["rec_amount_range"]["status"] == "failed", "range should fail")
    open_list = open_incidents("acceptance_recover")
    ensure(len(open_list) == 1, f"recover incident: {open_list}")
    incident = open_list[0]
    second = api("POST", "/api/validate", json={"pipeline_id": pipeline["id"]})
    ensure(second["run"]["status"] == "failed", "second run should fail")
    open_again = open_incidents("acceptance_recover")
    ensure(len(open_again) == 1 and open_again[0]["id"] == incident["id"], "duplicate incident created")
    ensure(open_again[0]["occurrence_count"] == 2, f"occurrence count: {open_again[0]['occurrence_count']}")
    checks["pipeline_registration_and_execution"] = True
    checks["repeated_failure_deduplicated"] = True

    quarantine = api("GET", "/api/quarantine", params={
        "dataset": "acceptance_recover", "status": "quarantined", "limit": 100})["items"]
    bad = [q for q in quarantine if q["record_key"] == "bad1"]
    ensure(len(bad) == 1, f"bad record quarantine: {quarantine}")
    qid = bad[0]["id"]
    replay = api("POST", f"/api/quarantine/{qid}/replay", expect=(200,),
                 json={"corrected_record": {"id": "bad1", "amount_cents": 250}})
    ensure(replay["status"] == "replayed", f"replay: {replay}")
    ensure(replay["validation"]["run"]["status"] == "passed", f"revalidation: {replay['validation']['run']}")
    ensure(replay["validation"]["run"]["records_rejected"] == 0, "rejected records after correction")
    ensure(replay["quarantine"]["status"] == "replayed", f"quarantine status: {replay['quarantine']}")
    incident_after = api("GET", f"/api/incidents/{incident['id']}")
    ensure(incident_after["status"] == "resolved", f"incident after replay: {incident_after}")
    ensure(open_incidents("acceptance_recover") == [], "incident should auto-resolve")
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS count, MIN(amount_cents) AS amount FROM data.acceptance_recover WHERE id='bad1'")
            row = cur.fetchone()
        ensure(row["count"] == 1 and row["amount"] == 250, f"corrected row: {row}")
    finally:
        conn.close()
    checks["corrected_record_passes_revalidation"] = True
    checks["incident_resolved_after_recovery"] = True
    checks["quarantine_marked_replayed"] = True

    replay_again = api("POST", f"/api/quarantine/{qid}/replay", expect=(200,),
                       json={"corrected_record": {"id": "bad1", "amount_cents": 250}})
    ensure(replay_again["status"] == "already_replayed", f"duplicate replay: {replay_again}")
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) AS count FROM data.acceptance_recover WHERE id='bad1'")
            ensure(cur.fetchone()["count"] == 1, "duplicate replay created a duplicate row")
    finally:
        conn.close()
    checks["duplicate_replay_protected"] = True

    # Rule versioning: update a rule, old version stays in history.
    v2 = add_rule(did, "rec_amount_range", "range", "amount_cents", {"min_value": 100, "max_value": 100000})
    ensure(v2["version"] == 2 and v2["active"], f"rule version bump: {v2}")
    versions = api("GET", f"/api/datasets/{did}/rules", params={"include_versions": True})["items"]
    versions_for_rule = [r for r in versions if r["name"] == "rec_amount_range"]
    ensure(len(versions_for_rule) == 2 and sum(1 for r in versions_for_rule if r["active"]) == 1,
           f"rule versions: {versions_for_rule}")
    rerun = validate("acceptance_recover")
    ensure(rerun["run"]["status"] == "passed", f"after version bump should pass: {rerun['run']}")
    ensure(rule_map(rerun)["rec_amount_range"]["rule_version"] == 2, "latest rule version not recorded")
    checks["rule_versioning"] = True


def scenario_concurrency(checks):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS data.acceptance_concurrency")
            cur.execute("CREATE TABLE data.acceptance_concurrency (id TEXT PRIMARY KEY, updated_at TIMESTAMPTZ)")
            cur.execute("INSERT INTO data.acceptance_concurrency VALUES ('c1', now() - interval '1 day')")
        conn.commit()
    finally:
        conn.close()
    ds = api("POST", "/api/datasets", json={
        "name": "acceptance_concurrency", "table_name": "acceptance_concurrency",
        "primary_key": "id", "owner": "qa",
    })
    add_rule(ds["id"], "conc_freshness", "freshness", "updated_at", {"max_age_seconds": 1})

    # Two validations race to create the same active incident. Both must succeed
    # and share one incident row with two occurrences (no rollback/500).
    def validate_once(_):
        return requests.post(f"{API}/api/validate", json={"dataset": "acceptance_concurrency"}, timeout=180)

    with ThreadPoolExecutor(max_workers=2) as pool:
        responses = list(pool.map(validate_once, range(2)))
    ensure(all(r.status_code == 200 for r in responses),
           f"concurrent validation statuses: {[r.status_code for r in responses]} {[r.text[:200] for r in responses]}")
    ensure(all(r.json()["run"]["status"] == "failed" for r in responses), "both runs should fail quality gate")
    incidents = open_incidents("acceptance_concurrency")
    ensure(len(incidents) == 1 and incidents[0]["occurrence_count"] == 2,
           f"one active incident expected with two occurrences: {incidents}")
    runs = api("GET", "/api/runs", params={"dataset": "acceptance_concurrency", "limit": 20})["items"]
    ensure(sum(1 for r in runs if r["status"] == "error") == 0, f"unexpected error runs: {runs}")
    checks["concurrent_critical_validations_share_one_incident"] = True

    # Concurrent rule updates must allocate unique versions, with one active rule.
    def update_rule(i):
        r = requests.post(f"{API}/api/datasets/{ds['id']}/rules", timeout=180, json={
            "name": "conc_freshness", "rule_type": "freshness", "column_name": "updated_at",
            "config": {"max_age_seconds": 2 + i}, "severity": "critical",
        })
        ensure(r.status_code == 201, f"concurrent rule update {i}: {r.status_code} {r.text[:300]}")
        return r.json()

    with ThreadPoolExecutor(max_workers=2) as pool:
        created = list(pool.map(update_rule, (0, 1)))
    versions = sorted(r["version"] for r in created)
    ensure(len(set(versions)) == 2 and versions == [2, 3], f"rule versions: {versions}")
    all_rules = api("GET", f"/api/datasets/{ds['id']}/rules", params={"include_versions": True})["items"]
    active = [r for r in all_rules if r["name"] == "conc_freshness" and r["active"]]
    ensure(len(active) == 1, f"active rule versions: {active}")
    checks["concurrent_rule_updates_allocate_unique_versions"] = True


def main():
    wait_api()
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    checks = {}
    values = setup_database()
    scenario_healthy_schema_change(checks)
    scenario_corruption_detection(checks)
    scenario_stale_and_incident_lifecycle(checks)
    scenario_distribution_and_volume(checks, values)
    scenario_warning_dataset(checks)
    scenario_recovery_and_replay(checks)
    scenario_concurrency(checks)

    for name in ("customers", "products", "orders", "payments", "events"):
        result = validate(name)["run"]
        ensure(result["status"] in ("passed", "warned"), f"healthy demo dataset {name}: {result}")
        ensure(result["critical_failures"] == [], f"demo dataset {name} critical failures: {result}")
    checks["healthy_demo_datasets_validate"] = True

    metrics_text = requests.get(f"{API}/metrics", timeout=30).text
    for metric in ("dataguard_validation_runs_total", "dataguard_quality_score",
                   "dataguard_quarantined_records_total", "dataguard_incidents_open",
                   "dataguard_freshness_seconds", "dataguard_rule_results_total",
                   "dataguard_validation_duration_seconds"):
        ensure(metric in metrics_text, f"metric missing: {metric}")
    checks["prometheus_metrics_exposed"] = True

    report = api("GET", "/api/quality/report")
    ensure(report["summary"]["datasets"] >= 11, f"datasets in report: {report['summary']}")
    ensure(report["summary"]["open_incidents"] >= 5, f"open incidents: {report['summary']}")
    ensure(report["summary"]["quarantined_records"] >= 5, f"quarantine count: {report['summary']}")
    ensure(any(d["critical_failures"] for d in report["datasets"]), "critical failures not surfaced")
    checks["quality_report_uses_persisted_results"] = True

    notifications = api("GET", "/api/notifications", params={"limit": 20})
    ensure(notifications["simulated"] is True and len(notifications["items"]) > 0, "simulated notifications")
    checks["simulated_notifications_recorded"] = True

    runs = api("GET", "/api/runs", params={"limit": 200})
    incidents = api("GET", "/api/incidents", params={"limit": 200})
    quarantine = api("GET", "/api/quarantine", params={"limit": 200})
    datasets = api("GET", "/api/datasets", params={"limit": 200})
    sample_run = runs["items"][0]["run_id"]
    sample_incident = open_incidents("acceptance_stale")[0]["id"]
    sample_quarantine = api("GET", "/api/quarantine", params={
        "dataset": "acceptance_recover", "limit": 100})["items"][0]["id"]
    evidence = {
        "passed": all(checks.values()),
        "checks": checks,
        "datasets_total": datasets["total"],
        "runs_total": runs["total"],
        "incidents_total": incidents["total"],
        "quarantine_total": quarantine["total"],
        "sample_run_id": sample_run,
        "sample_incident_id": sample_incident,
        "sample_quarantine_id": sample_quarantine,
        "quality_report_summary": report["summary"],
        "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
    }
    (EVIDENCE / "acceptance.json").write_text(json.dumps(evidence, indent=2), encoding="utf-8")
    print(json.dumps(evidence, indent=2))
    if not evidence["passed"]:
        raise SystemExit("Acceptance checks failed")
    print(f"ACCEPTANCE PASSED: {len(checks)} checks")


if __name__ == "__main__":
    main()
