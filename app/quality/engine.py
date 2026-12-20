"""Data quality engine: Great Expectations suites, SQL checks, incidents, quarantine and replay."""
from datetime import date, datetime, timezone
from decimal import Decimal
import json
import re
import threading
import time
from uuid import uuid4

import great_expectations as gx
import great_expectations.expectations as gxe
from psycopg2.extras import Json

from app import metrics
from app.config import sqlalchemy_url
from app.db import connect

IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")

GX_TYPES = {"not_null", "null_percent", "unique", "accepted_values", "range", "regex",
            "schema_columns", "row_count"}
SQL_TYPES = {"freshness", "referential", "reconciliation", "distribution", "custom_check"}
ALLOWED_RULE_TYPES = GX_TYPES | SQL_TYPES
ROW_LEVEL_TYPES = {"not_null", "null_percent", "unique", "accepted_values", "range", "regex", "referential"}
COLUMN_RULE_TYPES = {"not_null", "null_percent", "unique", "accepted_values", "range", "regex",
                     "freshness", "referential", "reconciliation", "distribution"}
CUSTOM_CHECKS = {
    "orders_paid_amount_positive":
        "SELECT COUNT(*) AS count FROM data.{table} WHERE status = 'paid' AND amount_cents <= 0",
}


def assert_identifier(value, field="identifier"):
    if not isinstance(value, str) or not IDENTIFIER_RE.match(value):
        raise ValueError(f"Invalid {field}: {value!r}. Use lowercase SQL identifiers.")
    return value


def jsonable(value):
    if value is None or isinstance(value, (bool, int, str)):
        return value
    if isinstance(value, float):
        return value if value == value and value not in (float("inf"), float("-inf")) else str(value)
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple, set)):
        return [jsonable(v) for v in value]
    return str(value)


def fetch_dataset(conn, dataset_id):
    with conn.cursor() as cur:
        cur.execute("SELECT * FROM datasets WHERE id=%s", (dataset_id,))
        row = cur.fetchone()
    if not row:
        raise KeyError(f"Dataset {dataset_id} not found")
    return dict(row)


def table_columns(conn, table):
    assert_identifier(table, "table_name")
    with conn.cursor() as cur:
        cur.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='data' AND table_name=%s ORDER BY ordinal_position",
            (table,),
        )
        return [r["column_name"] for r in cur.fetchall()]


def build_expectation(rule):
    rule_type = rule["rule_type"]
    cfg = rule.get("config") or {}
    col = rule.get("column_name")
    meta = {"rule_id": rule["id"], "rule_name": rule["name"], "rule_version": rule["version"]}
    if rule_type == "not_null":
        return gxe.ExpectColumnValuesToNotBeNull(column=col, meta=meta)
    if rule_type == "null_percent":
        max_null = float(cfg.get("max_null_percent", 0))
        mostly = max(0.000001, 1.0 - (max_null / 100.0))
        return gxe.ExpectColumnValuesToNotBeNull(column=col, mostly=mostly, meta=meta)
    if rule_type == "unique":
        return gxe.ExpectColumnValuesToBeUnique(column=col, meta=meta)
    if rule_type == "accepted_values":
        return gxe.ExpectColumnValuesToBeInSet(column=col, value_set=list(cfg["values"]), meta=meta)
    if rule_type == "range":
        kwargs = {"column": col, "meta": meta}
        if cfg.get("min_value") is not None:
            kwargs["min_value"] = cfg["min_value"]
        if cfg.get("max_value") is not None:
            kwargs["max_value"] = cfg["max_value"]
        return gxe.ExpectColumnValuesToBeBetween(**kwargs)
    if rule_type == "regex":
        return gxe.ExpectColumnValuesToMatchRegex(column=col, regex=cfg["pattern"], meta=meta)
    if rule_type == "schema_columns":
        return gxe.ExpectTableColumnsToMatchSet(column_set=list(cfg["columns"]), exact_match=True, meta=meta)
    if rule_type == "row_count":
        kwargs = {"meta": meta}
        if cfg.get("min_value") is not None:
            kwargs["min_value"] = cfg["min_value"]
        if cfg.get("max_value") is not None:
            kwargs["max_value"] = cfg["max_value"]
        return gxe.ExpectTableRowCountToBeBetween(**kwargs)
    raise ValueError(f"Unsupported Great Expectations rule type: {rule_type}")


def _gx_outcome(validation_result):
    payload = validation_result.to_json_dict()
    result = payload.get("result", {}) or {}
    unexpected = result.get("unexpected_count")
    success = bool(validation_result.success)
    if unexpected is None:
        unexpected = 0 if success else 1
    excerpt = {
        key: jsonable(result[key])
        for key in ("element_count", "unexpected_count", "unexpected_percent",
                    "observed_value", "partial_unexpected_counts")
        if key in result
    }
    partial = result.get("partial_unexpected_list") or []
    return {
        "success": success,
        "unexpected_count": int(unexpected or 0),
        "observed_value": jsonable(result.get("observed_value")),
        "details": {
            "expectation_type": payload.get("expectation_config", {}).get("type"),
            "result_excerpt": excerpt,
            "partial_unexpected_list": jsonable(partial[:20]),
        },
    }


GX_LOCK = threading.Lock()


def run_gx_suite(dataset, rules):
    gx_rules = [r for r in rules if r["rule_type"] in GX_TYPES]
    if not gx_rules:
        return {}, {}
    # Great Expectations ephemeral context creation/validation is serialized inside the
    # API process because concurrent GX suites caused intermittent rule errors when
    # multiple Airflow tasks validated datasets at the same time.
    with GX_LOCK:
        return _run_gx_suite_locked(dataset, gx_rules)


def _run_gx_suite_locked(dataset, gx_rules):
    outcomes = {}
    errors = {}
    context = gx.get_context(mode="ephemeral")
    try:
        datasource = context.data_sources.add_postgres(
            name=f"dataguard_pg_{uuid4().hex[:8]}", connection_string=sqlalchemy_url()
        )
        asset = datasource.add_table_asset(
            name=dataset["table_name"], table_name=dataset["table_name"], schema_name="data"
        )
        batch_definition = asset.add_batch_definition_whole_table("whole_table")
        batch = batch_definition.get_batch()
    except Exception as exc:
        for rule in gx_rules:
            errors[rule["id"]] = f"Great Expectations batch setup failed: {type(exc).__name__}: {exc}"
        return outcomes, errors
    suite = context.suites.add(gx.ExpectationSuite(name=f"dataguard_{dataset['name']}_{uuid4().hex[:8]}"))
    valid = []
    for rule in gx_rules:
        try:
            suite.add_expectation(build_expectation(rule))
            valid.append(rule)
        except Exception as exc:
            errors[rule["id"]] = f"Great Expectations expectation build failed: {type(exc).__name__}: {exc}"
    if not valid:
        return outcomes, errors
    results = None
    try:
        validation = batch.validate(suite)
        candidate = list(validation.results)
        if len(candidate) == len(valid):
            results = candidate
    except Exception as exc:
        for rule in valid:
            errors[rule["id"]] = f"Great Expectations suite validation failed: {type(exc).__name__}: {exc}"
        return outcomes, errors
    if results is None:
        results = []
        for rule in valid:
            try:
                results.append(batch.validate(build_expectation(rule)))
            except Exception as exc:
                errors[rule["id"]] = f"Great Expectations validation failed: {type(exc).__name__}: {exc}"
    for rule, result in zip(valid, results):
        if rule["id"] in errors:
            continue
        try:
            outcomes[rule["id"]] = _gx_outcome(result)
        except Exception as exc:
            errors[rule["id"]] = f"Great Expectations result parsing failed: {type(exc).__name__}: {exc}"
    return outcomes, errors


def evaluate_sql_rule(conn, dataset, rule):
    table = assert_identifier(dataset["table_name"], "table_name")
    rule_type = rule["rule_type"]
    col = rule.get("column_name")
    cfg = rule.get("config") or {}
    now = datetime.now(timezone.utc)
    with conn.cursor() as cur:
        if rule_type == "freshness":
            col = assert_identifier(col, "column_name")
            cur.execute(f"SELECT MAX({col}) AS max_value FROM data.{table}")
            max_value = cur.fetchone()["max_value"]
            limit = float(cfg.get("max_age_seconds", dataset.get("freshness_seconds") or 86400))
            if max_value is None:
                return {"success": False, "unexpected_count": 1, "observed_value": None,
                        "details": {"reason": "no_timestamp_values", "max_age_seconds": limit}}
            if max_value.tzinfo is None:
                max_value = max_value.replace(tzinfo=timezone.utc)
            age = (now - max_value).total_seconds()
            return {"success": age <= limit, "unexpected_count": 0 if age <= limit else 1,
                    "observed_value": {"max_value": jsonable(max_value), "age_seconds": round(age, 3),
                                       "max_age_seconds": limit},
                    "details": {"statistic": "now_utc - max(column)", "threshold_seconds": limit}}
        if rule_type == "referential":
            col = assert_identifier(col, "column_name")
            ref_table = assert_identifier(cfg["ref_table"], "ref_table")
            ref_col = assert_identifier(cfg["ref_column"], "ref_column")
            cur.execute(
                f"""SELECT COUNT(*) AS count FROM data.{table} t
                    WHERE t.{col} IS NOT NULL AND NOT EXISTS (
                        SELECT 1 FROM data.{ref_table} r WHERE r.{ref_col} = t.{col})"""
            )
            count = cur.fetchone()["count"]
            return {"success": count == 0, "unexpected_count": count,
                    "observed_value": {"orphan_rows": count, "ref_table": ref_table, "ref_column": ref_col},
                    "details": {"statistic": "orphan foreign-key row count"}}
        if rule_type == "reconciliation":
            col = assert_identifier(col, "column_name")
            right_table = assert_identifier(cfg["right_table"], "right_table")
            right_column = assert_identifier(cfg["right_column"], "right_column")
            method = cfg.get("method", "sum")
            if method not in ("sum", "count"):
                raise ValueError("reconciliation method must be sum or count")
            agg = "COALESCE(SUM({}), 0)" if method == "sum" else "COUNT({})"
            cur.execute(f"SELECT {agg.format(col)}::numeric AS value FROM data.{table}")
            left = cur.fetchone()["value"]
            cur.execute(f"SELECT {agg.format(right_column)}::numeric AS value FROM data.{right_table}")
            right = cur.fetchone()["value"]
            tolerance = Decimal(str(cfg.get("tolerance", 0)))
            diff = abs(Decimal(left) - Decimal(right))
            success = diff <= tolerance
            return {"success": success, "unexpected_count": 0 if success else 1,
                    "observed_value": {"method": method, "left": float(left), "right": float(right),
                                       "difference": float(diff), "tolerance": float(tolerance),
                                       "right_table": right_table},
                    "details": {"statistic": f"{method} reconciliation across tables"}}
        if rule_type == "distribution":
            col = assert_identifier(col, "column_name")
            baseline_mean = float(cfg["baseline_mean"])
            baseline_std = float(cfg["baseline_std"])
            z_threshold = float(cfg.get("z_threshold", 3.0))
            min_samples = int(cfg.get("min_samples", 30))
            cur.execute(
                f"SELECT AVG({col})::float AS mean, STDDEV_SAMP({col})::float AS std, COUNT({col}) AS n FROM data.{table}"
            )
            row = cur.fetchone()
            n = int(row["n"] or 0)
            mean = row["mean"]
            if n < min_samples or mean is None:
                return {"success": False, "unexpected_count": 1,
                        "observed_value": {"reason": "insufficient_samples", "n": n,
                                           "min_samples": min_samples, "mean": mean},
                        "details": {"statistic": "z-score of column mean vs stored baseline"}}
            std = float(row["std"] or 0.0)
            z_score = abs(float(mean) - baseline_mean) / max(baseline_std, 1e-9)
            success = z_score <= z_threshold
            return {"success": success, "unexpected_count": 0 if success else 1,
                    "observed_value": {"mean": round(float(mean), 4), "std": round(std, 4), "n": n,
                                       "baseline_mean": baseline_mean, "baseline_std": baseline_std,
                                       "z_score": round(z_score, 4), "z_threshold": z_threshold},
                    "details": {"method": "z-score of column mean against stored baseline",
                                "sample_size_assumption": f"requires at least {min_samples} non-null values"}}
        if rule_type == "custom_check":
            check_name = cfg.get("check")
            if check_name not in CUSTOM_CHECKS:
                raise ValueError(f"Unknown custom check: {check_name}")
            sql = CUSTOM_CHECKS[check_name].format(table=table)
            cur.execute(sql)
            count = cur.fetchone()["count"]
            return {"success": count == 0, "unexpected_count": count,
                    "observed_value": {"violating_rows": count, "check": check_name},
                    "details": {"sql": sql}}
    raise ValueError(f"Unsupported rule type: {rule_type}")


def extract_quarantine_rows(conn, dataset, rule):
    rule_type = rule["rule_type"]
    if rule_type not in ROW_LEVEL_TYPES:
        return []
    cfg = rule.get("config") or {}
    if cfg.get("quarantine") is False:
        return []
    table = assert_identifier(dataset["table_name"], "table_name")
    col = assert_identifier(rule.get("column_name"), "column_name")
    sql = None
    params = []
    if rule_type in ("not_null", "null_percent"):
        sql = f"SELECT * FROM data.{table} WHERE {col} IS NULL"
    elif rule_type == "unique":
        sql = (f"SELECT * FROM data.{table} WHERE {col} IN "
               f"(SELECT {col} FROM data.{table} WHERE {col} IS NOT NULL GROUP BY {col} HAVING COUNT(*) > 1)")
    elif rule_type == "accepted_values":
        values = list(cfg.get("values", []))
        sql = f"SELECT * FROM data.{table} WHERE {col} IS NULL OR NOT ({col} = ANY(%s))"
        params = [values]
    elif rule_type == "range":
        clauses = []
        if cfg.get("min_value") is not None:
            clauses.append(f"{col} < %s")
            params.append(cfg["min_value"])
        if cfg.get("max_value") is not None:
            clauses.append(f"{col} > %s")
            params.append(cfg["max_value"])
        if not clauses:
            return []
        sql = f"SELECT * FROM data.{table} WHERE " + " OR ".join(clauses)
    elif rule_type == "regex":
        sql = f"SELECT * FROM data.{table} WHERE {col} IS NULL OR ({col}::text !~ %s)"
        params = [cfg["pattern"]]
    elif rule_type == "referential":
        ref_table = assert_identifier(cfg["ref_table"], "ref_table")
        ref_col = assert_identifier(cfg["ref_column"], "ref_column")
        sql = (f"SELECT t.* FROM data.{table} t WHERE t.{col} IS NOT NULL AND NOT EXISTS "
               f"(SELECT 1 FROM data.{ref_table} r WHERE r.{ref_col} = t.{col})")
    if not sql:
        return []
    with conn.cursor() as cur:
        cur.execute(sql, params)
        return [dict(row) for row in cur.fetchall()]


def _record_metrics(dataset_name, results, score, status, quarantine_rows, duration_s, finished, conn, dataset_id):
    metrics.runs_total.labels(dataset=dataset_name, status=status).inc()
    metrics.quality_score.labels(dataset=dataset_name).set(score)
    metrics.quarantined_total.labels(dataset=dataset_name).inc(len(quarantine_rows))
    metrics.validation_duration.labels(dataset=dataset_name).observe(duration_s)
    for result in results:
        metrics.rule_results_total.labels(
            dataset=dataset_name, rule_type=result["rule_type"],
            status=result["status"], severity=result["severity"],
        ).inc()
        if result["rule_type"] == "freshness" and isinstance(result["observed_value"], dict):
            age = result["observed_value"].get("age_seconds")
            if age is not None:
                metrics.freshness_seconds.labels(dataset=dataset_name, column=result["column_name"] or "").set(float(age))
    if status in ("passed", "warned"):
        metrics.pipeline_last_success.labels(dataset=dataset_name).set(finished.timestamp())
    with conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) AS count FROM incidents WHERE dataset_id=%s AND status IN ('open','acknowledged')",
            (dataset_id,),
        )
        open_count = cur.fetchone()["count"]
    metrics.incidents_open.labels(dataset=dataset_name, severity="critical").set(open_count)


def validate_dataset(dataset_id, pipeline_id=None, triggered_by="api"):
    started = datetime.now(timezone.utc)
    t0 = time.perf_counter()
    run_id = f"run-{uuid4().hex[:12]}"
    conn = connect()
    dataset = None
    try:
        dataset = fetch_dataset(conn, dataset_id)
        with conn.cursor() as cur:
            cur.execute(
                "SELECT * FROM rules WHERE dataset_id=%s AND active=true ORDER BY id", (dataset_id,)
            )
            rules = [dict(r) for r in cur.fetchall()]
        columns = table_columns(conn, dataset["table_name"])
        if not columns:
            raise ValueError(f"Table data.{dataset['table_name']} does not exist")
        with conn.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) AS count FROM data.{dataset['table_name']}")
            records_processed = int(cur.fetchone()["count"])
        gx_outcomes, gx_errors = run_gx_suite(dataset, rules)
        results = []
        quarantine_rows = []
        for rule in rules:
            rule_started = time.perf_counter()
            rule_type = rule["rule_type"]
            if rule_type in GX_TYPES:
                if rule["id"] in gx_errors:
                    outcome = {"success": False, "unexpected_count": 0, "observed_value": None,
                               "details": {"error": gx_errors[rule["id"]]}}
                    outcome["error"] = gx_errors[rule["id"]]
                else:
                    outcome = gx_outcomes.get(rule["id"], {
                        "success": False, "unexpected_count": 0, "observed_value": None,
                        "details": {"error": "missing Great Expectations result"},
                    })
                    if "success" not in outcome:
                        outcome["error"] = "missing Great Expectations result"
            else:
                try:
                    outcome = evaluate_sql_rule(conn, dataset, rule)
                except Exception as exc:
                    outcome = {"success": False, "unexpected_count": 0, "observed_value": None,
                               "details": {"error": f"{type(exc).__name__}: {exc}"},
                               "error": f"{type(exc).__name__}: {exc}"}
            if outcome.get("error"):
                status = "error"
            elif outcome["success"]:
                status = "passed"
            else:
                status = "failed" if rule["severity"] == "critical" else "warning"
            details = dict(outcome.get("details") or {})
            if outcome.get("error"):
                details["error"] = outcome["error"]
            result = {
                "rule_id": rule["id"], "rule_name": rule["name"], "rule_type": rule_type,
                "column_name": rule.get("column_name"), "severity": rule["severity"],
                "rule_version": rule["version"], "status": status,
                "success": bool(outcome.get("success")),
                "unexpected_count": int(outcome.get("unexpected_count") or 0),
                "observed_value": jsonable(outcome.get("observed_value")),
                "details": jsonable(details),
                "duration_ms": int((time.perf_counter() - rule_started) * 1000),
            }
            results.append(result)
            if status in ("failed", "warning") and rule_type in ROW_LEVEL_TYPES:
                try:
                    rows = extract_quarantine_rows(conn, dataset, rule)
                except Exception as exc:
                    rows = []
                    result["details"]["quarantine_error"] = f"{type(exc).__name__}: {exc}"
                for row in rows:
                    key = str(row.get(dataset["primary_key"]))
                    quarantine_rows.append((rule, row, key))
        critical_failed = any(r["status"] == "failed" and r["severity"] == "critical" for r in results)
        has_error = any(r["status"] == "error" for r in results)
        has_warning = any(r["status"] == "warning" for r in results)
        if has_error:
            status = "error"
        elif critical_failed:
            status = "failed"
        elif has_warning:
            status = "warned"
        else:
            status = "passed"
        if results:
            score = round(sum(
                1.0 if r["status"] == "passed" else 0.5 if r["status"] == "warning" else 0.0
                for r in results
            ) / len(results) * 100.0, 2)
        else:
            score = 0.0
        duration_ms = int((time.perf_counter() - t0) * 1000)
        finished = datetime.now(timezone.utc)
        rule_versions = [{"rule": r["name"], "version": r["version"]} for r in rules]
        quarantined_new = 0
        incident_changes = []
        records_rejected = len({key for _, _, key in quarantine_rows})
        with conn.cursor() as cur:
            cur.execute(
                """INSERT INTO runs (run_id, dataset_id, pipeline_id, status, quality_score,
                       records_processed, records_rejected, started_at, finished_at, duration_ms,
                       rule_version_set, details)
                   VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                (run_id, dataset_id, pipeline_id, status, score, records_processed, records_rejected,
                 started, finished, duration_ms, Json(rule_versions),
                 Json({"triggered_by": triggered_by, "quarantined_rows_identified": len(quarantine_rows)})),
            )
            run_pk = cur.fetchone()["id"]
            for result in results:
                cur.execute(
                    """INSERT INTO rule_results (run_id, rule_id, rule_name, rule_type, column_name,
                           severity, rule_version, status, success, unexpected_count, observed_value,
                           details, duration_ms)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (run_id, result["rule_id"], result["rule_name"], result["rule_type"],
                     result["column_name"], result["severity"], result["rule_version"], result["status"],
                     result["success"], result["unexpected_count"], Json(result["observed_value"]),
                     Json(result["details"]), result["duration_ms"]),
                )
            for rule, row, key in quarantine_rows:
                metadata = {
                    "table": f"data.{dataset['table_name']}", "primary_key": dataset["primary_key"],
                    "primary_key_value": key, "rule_type": rule["rule_type"],
                    "column": rule.get("column_name"), "rule_version": rule["version"],
                    "source_run_id": run_id,
                }
                cur.execute(
                    """INSERT INTO quarantine (dataset_id, run_id, rule_name, reason, record_key,
                           record, source_metadata, rule_version)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                       ON CONFLICT (dataset_id, record_key, rule_name) WHERE status='quarantined'
                       DO NOTHING RETURNING id""",
                    (dataset_id, run_id, rule["name"],
                     f"{rule['rule_type']} violation on column {rule.get('column_name')}",
                     key, Json(jsonable(row)), Json(metadata), rule["version"]),
                )
                if cur.fetchone():
                    quarantined_new += 1
            cur.execute("UPDATE runs SET records_rejected=%s WHERE id=%s", (records_rejected, run_pk))
            for result in results:
                if result["status"] != "failed" or result["severity"] != "critical":
                    continue
                fingerprint = f"{dataset['name']}:{result['rule_name']}:critical"
                cur.execute(
                    "SELECT id FROM incidents WHERE fingerprint=%s AND status IN ('open','acknowledged') FOR UPDATE",
                    (fingerprint,),
                )
                existing = cur.fetchone()
                details = {
                    "rule_name": result["rule_name"], "rule_type": result["rule_type"],
                    "unexpected_count": result["unexpected_count"],
                    "observed_value": result["observed_value"], "latest_run_id": run_id,
                    "column": result["column_name"],
                }
                if existing:
                    incident_id = existing["id"]
                    cur.execute(
                        """UPDATE incidents SET occurrence_count = occurrence_count + 1,
                               last_detected_at=now(), details=%s WHERE id=%s""",
                        (Json(details), incident_id),
                    )
                    incident_changes.append({"id": incident_id, "rule": result["rule_name"], "created": False})
                else:
                    cur.execute(
                        """INSERT INTO incidents (fingerprint, dataset_id, pipeline_id, rule_name,
                               severity, status, title, details, occurrence_count, first_detected_at,
                               last_detected_at)
                           VALUES (%s,%s,%s,%s,'critical','open',%s,%s,1,now(),now()) RETURNING id""",
                        (fingerprint, dataset_id, pipeline_id, result["rule_name"],
                         f"{dataset['name']}: critical rule '{result['rule_name']}' failed",
                         Json(details)),
                    )
                    incident_id = cur.fetchone()["id"]
                    cur.execute(
                        """INSERT INTO notifications (incident_id, channel, target, message, simulated)
                           VALUES (%s,'local-log','data-ops',%s,true)""",
                        (incident_id,
                         f"[SIMULATED ALERT] {dataset['name']} critical rule {result['rule_name']} failed "
                         f"(unexpected_count={result['unexpected_count']}, run={run_id})"),
                    )
                    incident_changes.append({"id": incident_id, "rule": result["rule_name"], "created": True})
            critical_error = any(r["status"] == "error" and r["severity"] == "critical" for r in results)
            resolved_count = 0
            if not critical_failed and not critical_error:
                cur.execute(
                    """UPDATE incidents SET status='resolved', resolved_at=now(), resolution_note=%s
                       WHERE dataset_id=%s AND status IN ('open','acknowledged')""",
                    (f"Auto-resolved: critical rules passed on validation run {run_id}", dataset_id),
                )
                resolved_count = cur.rowcount
        conn.commit()
        duration_s = time.perf_counter() - t0
        _record_metrics(dataset["name"], results, score, status, quarantine_rows, duration_s,
                        finished, conn, dataset_id)
        run_payload = {
            "run_id": run_id, "dataset": dataset["name"], "dataset_id": dataset_id,
            "pipeline_id": pipeline_id, "status": status, "quality_score": score,
            "records_processed": records_processed, "records_rejected": records_rejected,
            "started_at": started.isoformat(), "finished_at": finished.isoformat(),
            "duration_ms": duration_ms, "triggered_by": triggered_by,
            "rule_versions": rule_versions,
            "critical_failures": [r["rule_name"] for r in results
                                  if r["status"] == "failed" and r["severity"] == "critical"],
            "warnings": [r["rule_name"] for r in results if r["status"] == "warning"],
            "errors": [r["rule_name"] for r in results if r["status"] == "error"],
            "quarantined_rows_identified": len(quarantine_rows),
            "quarantined_rows_new": quarantined_new,
            "incidents_created": sum(1 for i in incident_changes if i["created"]),
            "incidents_updated": sum(1 for i in incident_changes if not i["created"]),
            "incidents_auto_resolved": resolved_count,
            "incident_changes": incident_changes,
            "score_method": "passed=1, warning=0.5, failed/error=0 averaged over active rules * 100; informational only",
        }
        return {
            "run": run_payload,
            "rule_results": [
                {k: v for k, v in r.items() if k != "details"} | {"details": r["details"]}
                for r in results
            ],
        }
    except KeyError:
        raise
    except Exception as exc:
        conn.rollback()
        finished = datetime.now(timezone.utc)
        duration_ms = int((time.perf_counter() - t0) * 1000)
        error_run_id = f"run-{uuid4().hex[:12]}"
        try:
            with conn.cursor() as cur:
                cur.execute(
                    """INSERT INTO runs (run_id, dataset_id, pipeline_id, status, quality_score,
                           records_processed, records_rejected, started_at, finished_at, duration_ms,
                           rule_version_set, details)
                       VALUES (%s,%s,%s,'error',0,0,0,%s,%s,%s,'[]'::jsonb,%s)""",
                    (error_run_id, dataset_id, pipeline_id, started, finished, duration_ms,
                     Json({"triggered_by": triggered_by, "error": f"{type(exc).__name__}: {exc}"})),
                )
            conn.commit()
            if dataset:
                metrics.runs_total.labels(dataset=dataset["name"], status="error").inc()
                metrics.validation_duration.labels(dataset=dataset["name"]).observe(time.perf_counter() - t0)
        except Exception:
            conn.rollback()
        raise
    finally:
        conn.close()


def replay_quarantine(quarantine_id, corrected_record=None):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT q.*, d.name AS dataset_name, d.table_name, d.primary_key, d.id AS dataset_id
                   FROM quarantine q JOIN datasets d ON d.id = q.dataset_id WHERE q.id=%s""",
                (quarantine_id,),
            )
            item = cur.fetchone()
        if not item:
            raise KeyError(f"Quarantine record {quarantine_id} not found")
        item = dict(item)
        if item["status"] == "replayed":
            return {"status": "already_replayed", "quarantine_id": quarantine_id,
                    "revalidation_run_id": item["revalidation_run_id"]}, 200
        table = assert_identifier(item["table_name"], "table_name")
        pk = assert_identifier(item["primary_key"], "primary_key")
        columns = table_columns(conn, table)
        original = item["record"] if isinstance(item["record"], dict) else {}
        corrected = corrected_record or {}
        if not isinstance(corrected, dict):
            raise ValueError("corrected_record must be an object")
        unknown = [key for key in corrected if key not in columns]
        if unknown:
            raise ValueError(f"Unknown columns in corrected_record: {unknown}")
        merged = {**original, **corrected}
        merged = {key: value for key, value in merged.items() if key in columns}
        if pk not in merged or merged.get(pk) is None:
            raise ValueError(f"corrected_record must include primary key '{pk}'")
        update_columns = [c for c in columns if c != pk and c in merged]
        with conn.cursor() as cur:
            cur.execute(f"SELECT 1 FROM data.{table} WHERE {pk} = %s", (merged[pk],))
            exists = cur.fetchone() is not None
            if exists:
                cur.execute(f"SELECT * FROM data.{table} WHERE {pk} = %s", (merged[pk],))
                existing_row = dict(cur.fetchone())
                update_columns = [c for c in update_columns
                                  if jsonable(existing_row.get(c)) != jsonable(merged.get(c))]
                if update_columns:
                    set_sql = ", ".join(f"{c} = %s" for c in update_columns)
                    cur.execute(
                        f"UPDATE data.{table} SET {set_sql} WHERE {pk} = %s",
                        [merged[c] for c in update_columns] + [merged[pk]],
                    )
            else:
                insert_cols = [c for c in columns if c in merged]
                col_sql = ", ".join(insert_cols)
                placeholders = ", ".join(["%s"] * len(insert_cols))
                cur.execute(
                    f"INSERT INTO data.{table} ({col_sql}) VALUES ({placeholders})",
                    [merged[c] for c in insert_cols],
                )
        conn.commit()
    finally:
        conn.close()
    validation = validate_dataset(item["dataset_id"], triggered_by="quarantine_replay")
    run = validation["run"]
    outcome_status = "replayed" if run["status"] in ("passed", "warned") else "revalidation_failed"
    conn2 = connect()
    try:
        with conn2.cursor() as cur:
            if outcome_status == "replayed":
                cur.execute(
                    "UPDATE quarantine SET status='replayed', replayed_at=now(), revalidation_run_id=%s WHERE id=%s",
                    (run["run_id"], quarantine_id),
                )
            cur.execute("SELECT * FROM quarantine WHERE id=%s", (quarantine_id,))
            updated = dict(cur.fetchone())
        conn2.commit()
    finally:
        conn2.close()
    payload = {
        "status": outcome_status, "quarantine_id": quarantine_id,
        "correction_applied": corrected_record or {},
        "validation": validation,
        "quarantine": {
            "id": updated["id"], "status": updated["status"], "replayed_at": jsonable(updated["replayed_at"]),
            "revalidation_run_id": updated["revalidation_run_id"],
        },
    }
    return payload, 200 if outcome_status == "replayed" else 422
