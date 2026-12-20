from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import Any, Optional

from fastapi import FastAPI, HTTPException, Query, Response
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from pydantic import BaseModel, Field

from app.config import auto_seed_enabled
from app.datasets.demo import seed_demo
from app.db import apply_migrations, connect
from app.quality.engine import (
    ALLOWED_RULE_TYPES, COLUMN_RULE_TYPES, CUSTOM_CHECKS, assert_identifier,
    jsonable, replay_quarantine, table_columns, validate_dataset,
)


@asynccontextmanager
async def lifespan(app):
    apply_migrations()
    if auto_seed_enabled():
        seed_demo()
    yield


app = FastAPI(
    title="DataGuard",
    version="1.0.0",
    description="Configurable data quality, quarantine, incident and pipeline observability platform.",
    lifespan=lifespan,
)


class DatasetCreate(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    table_name: str
    primary_key: str
    description: Optional[str] = None
    owner: Optional[str] = None
    freshness_column: Optional[str] = None
    freshness_seconds: Optional[int] = Field(default=None, ge=1)
    expected_columns: Optional[list[str]] = None


class RuleCreate(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    rule_type: str
    column_name: Optional[str] = None
    config: dict[str, Any] = Field(default_factory=dict)
    severity: str = "critical"


class PipelineCreate(BaseModel):
    name: str = Field(min_length=1, max_length=64)
    dataset_id: int
    schedule_seconds: int = Field(default=86400, ge=1)
    freshness_seconds: Optional[int] = Field(default=None, ge=1)


class ValidateRequest(BaseModel):
    dataset_id: Optional[int] = None
    dataset: Optional[str] = None
    pipeline_id: Optional[int] = None
    triggered_by: Optional[str] = "api"


class IncidentAcknowledge(BaseModel):
    acknowledged_by: str = Field(min_length=1, max_length=128)


class IncidentResolve(BaseModel):
    resolution_note: str = Field(min_length=1, max_length=1000)


class ReplayRequest(BaseModel):
    corrected_record: dict[str, Any] = Field(default_factory=dict)


def _validate_rule_payload(conn, dataset, payload):
    if payload.rule_type not in ALLOWED_RULE_TYPES:
        raise HTTPException(422, f"Unsupported rule_type. Allowed: {sorted(ALLOWED_RULE_TYPES)}")
    if payload.severity not in ("critical", "warning"):
        raise HTTPException(422, "severity must be 'critical' or 'warning'")
    columns = table_columns(conn, dataset["table_name"])
    config = dict(payload.config or {})
    if payload.rule_type in COLUMN_RULE_TYPES:
        if not payload.column_name:
            raise HTTPException(422, f"column_name is required for {payload.rule_type}")
        try:
            assert_identifier(payload.column_name, "column_name")
        except ValueError as exc:
            raise HTTPException(422, str(exc))
        if payload.column_name not in columns:
            raise HTTPException(422, f"Column '{payload.column_name}' does not exist in data.{dataset['table_name']}")
    if payload.rule_type == "accepted_values":
        if not isinstance(config.get("values"), list) or not config["values"]:
            raise HTTPException(422, "accepted_values requires a non-empty 'values' list")
    if payload.rule_type == "range":
        if config.get("min_value") is None and config.get("max_value") is None:
            raise HTTPException(422, "range requires min_value and/or max_value")
    if payload.rule_type == "regex":
        pattern = config.get("pattern")
        if not isinstance(pattern, str) or not pattern:
            raise HTTPException(422, "regex requires 'pattern'")
        try:
            import re as _re
            _re.compile(pattern)
        except Exception as exc:
            raise HTTPException(422, f"Invalid regex pattern: {exc}")
    if payload.rule_type == "schema_columns":
        cols = config.get("columns")
        if not isinstance(cols, list) or not cols:
            raise HTTPException(422, "schema_columns requires a non-empty 'columns' list")
        for col in cols:
            try:
                assert_identifier(col, "schema column")
            except ValueError as exc:
                raise HTTPException(422, str(exc))
    if payload.rule_type == "row_count":
        if config.get("min_value") is None and config.get("max_value") is None:
            raise HTTPException(422, "row_count requires min_value and/or max_value")
    if payload.rule_type == "referential":
        for key in ("ref_table", "ref_column"):
            if not config.get(key):
                raise HTTPException(422, f"referential requires '{key}'")
            try:
                assert_identifier(config[key], key)
            except ValueError as exc:
                raise HTTPException(422, str(exc))
    if payload.rule_type == "reconciliation":
        for key in ("right_table", "right_column"):
            if not config.get(key):
                raise HTTPException(422, f"reconciliation requires '{key}'")
            try:
                assert_identifier(config[key], key)
            except ValueError as exc:
                raise HTTPException(422, str(exc))
        if config.get("method", "sum") not in ("sum", "count"):
            raise HTTPException(422, "reconciliation method must be 'sum' or 'count'")
    if payload.rule_type == "distribution":
        for key in ("baseline_mean", "baseline_std"):
            if key not in config:
                raise HTTPException(422, f"distribution requires '{key}'")
    if payload.rule_type == "custom_check":
        check = config.get("check")
        if check not in CUSTOM_CHECKS:
            raise HTTPException(422, f"Unknown custom check. Allowed: {sorted(CUSTOM_CHECKS)}")
    return config


def _serialize_rule(row):
    return {
        "id": row["id"], "dataset_id": row["dataset_id"], "name": row["name"],
        "rule_type": row["rule_type"], "column_name": row["column_name"],
        "config": row["config"], "severity": row["severity"], "version": row["version"],
        "active": row["active"], "created_at": jsonable(row["created_at"]),
    }


def _serialize_dataset(row):
    return {
        "id": row["id"], "name": row["name"], "table_name": row["table_name"],
        "primary_key": row["primary_key"], "description": row["description"], "owner": row["owner"],
        "freshness_column": row["freshness_column"], "freshness_seconds": row["freshness_seconds"],
        "expected_columns": row["expected_columns"], "created_at": jsonable(row["created_at"]),
    }


def _serialize_incident(row):
    return {
        "id": row["id"], "fingerprint": row["fingerprint"], "dataset_id": row["dataset_id"],
        "dataset": row.get("dataset_name"), "pipeline_id": row["pipeline_id"],
        "rule_name": row["rule_name"], "severity": row["severity"], "status": row["status"],
        "title": row["title"], "details": row["details"], "occurrence_count": row["occurrence_count"],
        "first_detected_at": jsonable(row["first_detected_at"]),
        "last_detected_at": jsonable(row["last_detected_at"]),
        "acknowledged_at": jsonable(row["acknowledged_at"]), "acknowledged_by": row["acknowledged_by"],
        "resolved_at": jsonable(row["resolved_at"]), "resolution_note": row["resolution_note"],
    }


def _incident_query(conn, where="", params=(), limit=50, offset=0):
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT i.*, d.name AS dataset_name FROM incidents i
                JOIN datasets d ON d.id = i.dataset_id {where}
                ORDER BY i.id DESC LIMIT %s OFFSET %s""",
            tuple(params) + (limit, offset),
        )
        return [_serialize_incident(r) for r in cur.fetchall()]


@app.get("/health")
def health():
    try:
        conn = connect()
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS ok")
                cur.fetchone()
        finally:
            conn.close()
        return {"status": "ok", "service": "dataguard", "time": datetime.now(timezone.utc).isoformat()}
    except Exception as exc:
        return JSONResponse(status_code=503, content={"status": "unavailable", "error": str(exc)})


@app.get("/metrics")
def metrics_endpoint():
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.post("/api/datasets", status_code=201)
def create_dataset(payload: DatasetCreate):
    try:
        assert_identifier(payload.table_name, "table_name")
        assert_identifier(payload.primary_key, "primary_key")
        if payload.freshness_column:
            assert_identifier(payload.freshness_column, "freshness_column")
        if payload.expected_columns:
            for col in payload.expected_columns:
                assert_identifier(col, "expected column")
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    conn = connect()
    try:
        columns = table_columns(conn, payload.table_name)
        if not columns:
            raise HTTPException(404, f"Table data.{payload.table_name} not found")
        if payload.primary_key not in columns:
            raise HTTPException(422, f"primary_key '{payload.primary_key}' not in table columns")
        from psycopg2.extras import Json
        from psycopg2 import errors
        with conn.cursor() as cur:
            try:
                cur.execute(
                    """INSERT INTO datasets (name, table_name, primary_key, description, owner,
                           freshness_column, freshness_seconds, expected_columns)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING *""",
                    (payload.name, payload.table_name, payload.primary_key, payload.description,
                     payload.owner, payload.freshness_column, payload.freshness_seconds,
                     Json(payload.expected_columns)),
                )
            except errors.UniqueViolation:
                conn.rollback()
                raise HTTPException(409, f"Dataset '{payload.name}' already exists")
            row = cur.fetchone()
        conn.commit()
        return _serialize_dataset(row)
    finally:
        conn.close()


@app.get("/api/datasets")
def list_datasets(limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets ORDER BY id LIMIT %s OFFSET %s", (limit, offset))
            rows = cur.fetchall()
            cur.execute("SELECT COUNT(*) AS count FROM datasets")
            total = cur.fetchone()["count"]
        return {"total": total, "limit": limit, "offset": offset, "items": [_serialize_dataset(r) for r in rows]}
    finally:
        conn.close()


@app.get("/api/datasets/{dataset_id}")
def get_dataset(dataset_id: int):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets WHERE id=%s", (dataset_id,))
            row = cur.fetchone()
        if not row:
            raise HTTPException(404, "Dataset not found")
        return _serialize_dataset(row)
    finally:
        conn.close()


@app.post("/api/datasets/{dataset_id}/rules", status_code=201)
def create_rule(dataset_id: int, payload: RuleCreate):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets WHERE id=%s", (dataset_id,))
            dataset = cur.fetchone()
        if not dataset:
            raise HTTPException(404, "Dataset not found")
        config = _validate_rule_payload(conn, dataset, payload)
        from psycopg2.extras import Json
        from psycopg2 import errors
        with conn.cursor() as cur:
            # Serialize version allocation for this dataset/rule name. Two concurrent
            # updates must produce consecutive versions instead of a unique conflict.
            cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s), %s)",
                        (payload.name, dataset_id))
            cur.execute(
                "SELECT COALESCE(MAX(version), 0) AS v FROM rules WHERE dataset_id=%s AND name=%s",
                (dataset_id, payload.name),
            )
            version = int(cur.fetchone()["v"]) + 1
            cur.execute(
                "UPDATE rules SET active=false WHERE dataset_id=%s AND name=%s AND active=true",
                (dataset_id, payload.name),
            )
            try:
                cur.execute(
                    """INSERT INTO rules (dataset_id, name, rule_type, column_name, config, severity, version, active)
                       VALUES (%s,%s,%s,%s,%s,%s,%s,true) RETURNING *""",
                    (dataset_id, payload.name, payload.rule_type, payload.column_name,
                     Json(config), payload.severity, version),
                )
            except errors.UniqueViolation:
                conn.rollback()
                raise HTTPException(409, f"Rule '{payload.name}' was updated concurrently; retry")
            row = cur.fetchone()
        conn.commit()
        return _serialize_rule(row)
    finally:
        conn.close()


@app.get("/api/datasets/{dataset_id}/rules")
def list_rules(dataset_id: int, include_versions: bool = False):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets WHERE id=%s", (dataset_id,))
            if not cur.fetchone():
                raise HTTPException(404, "Dataset not found")
            if include_versions:
                cur.execute("SELECT * FROM rules WHERE dataset_id=%s ORDER BY name, version", (dataset_id,))
            else:
                cur.execute("SELECT * FROM rules WHERE dataset_id=%s AND active=true ORDER BY id", (dataset_id,))
            rows = cur.fetchall()
        return {"items": [_serialize_rule(r) for r in rows]}
    finally:
        conn.close()


@app.post("/api/pipelines", status_code=201)
def create_pipeline(payload: PipelineCreate):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM datasets WHERE id=%s", (payload.dataset_id,))
            if not cur.fetchone():
                raise HTTPException(404, "Dataset not found")
            from psycopg2 import errors
            try:
                cur.execute(
                    """INSERT INTO pipelines (name, dataset_id, schedule_seconds, freshness_seconds)
                       VALUES (%s,%s,%s,%s) RETURNING *""",
                    (payload.name, payload.dataset_id, payload.schedule_seconds, payload.freshness_seconds),
                )
            except errors.UniqueViolation:
                conn.rollback()
                raise HTTPException(409, f"Pipeline '{payload.name}' already exists")
            row = cur.fetchone()
        conn.commit()
        return {
            "id": row["id"], "name": row["name"], "dataset_id": row["dataset_id"],
            "schedule_seconds": row["schedule_seconds"], "freshness_seconds": row["freshness_seconds"],
            "created_at": jsonable(row["created_at"]),
        }
    finally:
        conn.close()


@app.get("/api/pipelines")
def list_pipelines(limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT p.*, d.name AS dataset_name FROM pipelines p JOIN datasets d ON d.id = p.dataset_id
                   ORDER BY p.id LIMIT %s OFFSET %s""",
                (limit, offset),
            )
            rows = cur.fetchall()
        return {"items": [{
            "id": r["id"], "name": r["name"], "dataset_id": r["dataset_id"],
            "dataset": r["dataset_name"], "schedule_seconds": r["schedule_seconds"],
            "freshness_seconds": r["freshness_seconds"], "created_at": jsonable(r["created_at"]),
        } for r in rows]}
    finally:
        conn.close()


@app.post("/api/validate")
def run_validation(payload: ValidateRequest):
    conn = connect()
    try:
        dataset_id = payload.dataset_id
        pipeline_id = payload.pipeline_id
        if pipeline_id is not None:
            with conn.cursor() as cur:
                cur.execute("SELECT * FROM pipelines WHERE id=%s", (pipeline_id,))
                pipeline = cur.fetchone()
            if not pipeline:
                raise HTTPException(404, "Pipeline not found")
            if dataset_id is None:
                dataset_id = pipeline["dataset_id"]
        if dataset_id is None and payload.dataset:
            with conn.cursor() as cur:
                cur.execute("SELECT id FROM datasets WHERE name=%s", (payload.dataset,))
                row = cur.fetchone()
            if not row:
                raise HTTPException(404, f"Dataset '{payload.dataset}' not found")
            dataset_id = row["id"]
        if dataset_id is None:
            raise HTTPException(422, "Provide dataset_id, dataset or pipeline_id")
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM datasets WHERE id=%s", (dataset_id,))
            if not cur.fetchone():
                raise HTTPException(404, "Dataset not found")
    finally:
        conn.close()
    try:
        return validate_dataset(dataset_id, pipeline_id=pipeline_id, triggered_by=payload.triggered_by or "api")
    except KeyError as exc:
        raise HTTPException(404, str(exc))
    except Exception as exc:
        raise HTTPException(500, f"Validation failed to execute: {type(exc).__name__}: {exc}")


@app.get("/api/runs")
def list_runs(dataset: Optional[str] = None, status: Optional[str] = None,
              limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)):
    clauses = []
    params = []
    if dataset:
        clauses.append("d.name = %s")
        params.append(dataset)
    if status:
        clauses.append("r.status = %s")
        params.append(status)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT r.*, d.name AS dataset_name, d.dataset_id_placeholder FROM runs r
                    JOIN datasets d ON d.id = r.dataset_id {where} ORDER BY r.id DESC LIMIT %s OFFSET %s""".replace(
                    ", d.dataset_id_placeholder", ""),
                tuple(params) + (limit, offset),
            )
            rows = cur.fetchall()
            cur.execute(
                f"SELECT COUNT(*) AS count FROM runs r JOIN datasets d ON d.id = r.dataset_id {where}",
                tuple(params),
            )
            total = cur.fetchone()["count"]
        return {"total": total, "limit": limit, "offset": offset, "items": [{
            "id": r["id"], "run_id": r["run_id"], "dataset": r["dataset_name"],
            "dataset_id": r["dataset_id"], "pipeline_id": r["pipeline_id"], "status": r["status"],
            "quality_score": float(r["quality_score"]) if r["quality_score"] is not None else None,
            "records_processed": r["records_processed"], "records_rejected": r["records_rejected"],
            "started_at": jsonable(r["started_at"]), "finished_at": jsonable(r["finished_at"]),
            "duration_ms": r["duration_ms"], "details": r["details"],
        } for r in rows]}
    finally:
        conn.close()


@app.get("/api/runs/{run_id}")
def get_run(run_id: str):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT r.*, d.name AS dataset_name FROM runs r JOIN datasets d ON d.id = r.dataset_id
                   WHERE r.run_id=%s""",
                (run_id,),
            )
            run = cur.fetchone()
            if not run:
                raise HTTPException(404, "Run not found")
            cur.execute("SELECT * FROM rule_results WHERE run_id=%s ORDER BY id", (run_id,))
            results = cur.fetchall()
        return {
            "run": {
                "id": run["id"], "run_id": run["run_id"], "dataset": run["dataset_name"],
                "dataset_id": run["dataset_id"], "pipeline_id": run["pipeline_id"],
                "status": run["status"],
                "quality_score": float(run["quality_score"]) if run["quality_score"] is not None else None,
                "records_processed": run["records_processed"], "records_rejected": run["records_rejected"],
                "started_at": jsonable(run["started_at"]), "finished_at": jsonable(run["finished_at"]),
                "duration_ms": run["duration_ms"], "rule_versions": run["rule_version_set"],
                "details": run["details"],
            },
            "rule_results": [{
                "rule_id": r["rule_id"], "rule_name": r["rule_name"], "rule_type": r["rule_type"],
                "column_name": r["column_name"], "severity": r["severity"],
                "rule_version": r["rule_version"], "status": r["status"], "success": r["success"],
                "unexpected_count": r["unexpected_count"], "observed_value": r["observed_value"],
                "details": r["details"], "duration_ms": r["duration_ms"],
            } for r in results],
        }
    finally:
        conn.close()


@app.get("/api/quality/report")
def quality_report():
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """SELECT d.id, d.name, d.table_name, d.owner,
                       r.run_id, r.status AS latest_status, r.quality_score, r.finished_at,
                       r.records_processed, r.records_rejected,
                       (SELECT COUNT(*) FROM incidents i WHERE i.dataset_id=d.id
                          AND i.status IN ('open','acknowledged')) AS open_incidents,
                       (SELECT COUNT(*) FROM quarantine q WHERE q.dataset_id=d.id
                          AND q.status='quarantined') AS quarantined_records,
                       ARRAY(SELECT rr.rule_name FROM rule_results rr WHERE rr.run_id=r.run_id
                          AND rr.status='failed' AND rr.severity='critical' ORDER BY rr.id) AS critical_failures
                   FROM datasets d
                   LEFT JOIN LATERAL (
                       SELECT * FROM runs r WHERE r.dataset_id=d.id ORDER BY r.id DESC LIMIT 1
                   ) r ON true
                   ORDER BY d.name""",
            )
            rows = cur.fetchall()
            cur.execute("SELECT COUNT(*) AS count FROM incidents WHERE status IN ('open','acknowledged')")
            open_incidents = cur.fetchone()["count"]
            cur.execute("SELECT COUNT(*) AS count FROM quarantine WHERE status='quarantined'")
            quarantined = cur.fetchone()["count"]
            cur.execute("SELECT COUNT(*) AS count FROM datasets")
            dataset_count = cur.fetchone()["count"]
        critical_failure_count = 0
        datasets = []
        for r in rows:
            critical_failures = list(r["critical_failures"] or [])
            latest_status = r["latest_status"]
            critical_failure_count += len(critical_failures)
            datasets.append({
                "id": r["id"], "name": r["name"], "table": f"data.{r['table_name']}", "owner": r["owner"],
                "latest_run_id": r["run_id"], "latest_status": latest_status,
                "healthy": latest_status in ("passed", "warned") and not critical_failures,
                "quality_score": float(r["quality_score"]) if r["quality_score"] is not None else None,
                "critical_failures": critical_failures,
                "last_evaluated_at": jsonable(r["finished_at"]),
                "records_processed": r["records_processed"], "records_rejected": r["records_rejected"],
                "open_incidents": r["open_incidents"], "quarantined_records": r["quarantined_records"],
            })
        return {
            "generated_at": datetime.now(timezone.utc).isoformat(),
            "summary": {
                "datasets": dataset_count,
                "datasets_with_critical_failures": sum(1 for d in datasets if d["critical_failures"]),
                "open_incidents": open_incidents,
                "quarantined_records": quarantined,
                "critical_rule_failures_latest_run": critical_failure_count,
            },
            "datasets": datasets,
            "score_method": "Per-rule: passed=1, warning=0.5, failed/error=0; dataset score = mean * 100. Informational only; critical failures always surface separately.",
        }
    finally:
        conn.close()


@app.get("/api/incidents")
def list_incidents(status: Optional[str] = None, dataset: Optional[str] = None,
                   limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)):
    clauses = []
    params = []
    if status:
        clauses.append("i.status = %s")
        params.append(status)
    if dataset:
        clauses.append("d.name = %s")
        params.append(dataset)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    conn = connect()
    try:
        items = _incident_query(conn, where, params, limit, offset)
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) AS count FROM incidents i JOIN datasets d ON d.id = i.dataset_id {where}",
                tuple(params),
            )
            total = cur.fetchone()["count"]
        return {"total": total, "limit": limit, "offset": offset, "items": items}
    finally:
        conn.close()


@app.get("/api/incidents/{incident_id}")
def get_incident(incident_id: int):
    conn = connect()
    try:
        items = _incident_query(conn, "WHERE i.id = %s", (incident_id,), 1, 0)
        if not items:
            raise HTTPException(404, "Incident not found")
        return items[0]
    finally:
        conn.close()


@app.post("/api/incidents/{incident_id}/acknowledge")
def acknowledge_incident(incident_id: int, payload: IncidentAcknowledge):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE incidents SET status='acknowledged', acknowledged_at=now(), acknowledged_by=%s
                   WHERE id=%s AND status='open' RETURNING id""",
                (payload.acknowledged_by, incident_id),
            )
            updated = cur.fetchone()
            if not updated:
                cur.execute("SELECT status FROM incidents WHERE id=%s", (incident_id,))
                current = cur.fetchone()
                if not current:
                    raise HTTPException(404, "Incident not found")
                raise HTTPException(409, f"Incident cannot be acknowledged from status '{current['status']}'")
        conn.commit()
        return _incident_query(conn, "WHERE i.id = %s", (incident_id,), 1, 0)[0]
    finally:
        conn.close()


@app.post("/api/incidents/{incident_id}/resolve")
def resolve_incident(incident_id: int, payload: IncidentResolve):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                """UPDATE incidents SET status='resolved', resolved_at=now(), resolution_note=%s
                   WHERE id=%s AND status IN ('open','acknowledged') RETURNING id""",
                (payload.resolution_note, incident_id),
            )
            updated = cur.fetchone()
            if not updated:
                cur.execute("SELECT status FROM incidents WHERE id=%s", (incident_id,))
                current = cur.fetchone()
                if not current:
                    raise HTTPException(404, "Incident not found")
                raise HTTPException(409, f"Incident cannot be resolved from status '{current['status']}'")
        conn.commit()
        return _incident_query(conn, "WHERE i.id = %s", (incident_id,), 1, 0)[0]
    finally:
        conn.close()


@app.post("/api/incidents/{incident_id}/revalidate")
def revalidate_incident(incident_id: int):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT dataset_id, pipeline_id FROM incidents WHERE id=%s", (incident_id,))
            incident = cur.fetchone()
        if not incident:
            raise HTTPException(404, "Incident not found")
    finally:
        conn.close()
    result = validate_dataset(incident["dataset_id"], pipeline_id=incident["pipeline_id"],
                              triggered_by="incident_revalidation")
    conn = connect()
    try:
        incident_row = _incident_query(conn, "WHERE i.id = %s", (incident_id,), 1, 0)[0]
    finally:
        conn.close()
    return {"incident": incident_row, "validation": result}


@app.get("/api/quarantine")
def list_quarantine(dataset: Optional[str] = None, status: Optional[str] = None,
                    limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)):
    clauses = []
    params = []
    if dataset:
        clauses.append("d.name = %s")
        params.append(dataset)
    if status:
        clauses.append("q.status = %s")
        params.append(status)
    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT q.*, d.name AS dataset_name FROM quarantine q
                    JOIN datasets d ON d.id = q.dataset_id {where}
                    ORDER BY q.id DESC LIMIT %s OFFSET %s""",
                tuple(params) + (limit, offset),
            )
            rows = cur.fetchall()
            cur.execute(
                f"SELECT COUNT(*) AS count FROM quarantine q JOIN datasets d ON d.id = q.dataset_id {where}",
                tuple(params),
            )
            total = cur.fetchone()["count"]
        return {"total": total, "limit": limit, "offset": offset, "items": [{
            "id": r["id"], "dataset_id": r["dataset_id"], "dataset": r["dataset_name"],
            "run_id": r["run_id"], "rule_name": r["rule_name"], "reason": r["reason"],
            "record_key": r["record_key"], "record": r["record"], "source_metadata": r["source_metadata"],
            "rule_version": r["rule_version"], "status": r["status"],
            "created_at": jsonable(r["created_at"]), "replayed_at": jsonable(r["replayed_at"]),
            "revalidation_run_id": r["revalidation_run_id"],
        } for r in rows]}
    finally:
        conn.close()


@app.post("/api/quarantine/{quarantine_id}/replay")
def replay_quarantine_endpoint(quarantine_id: int, payload: ReplayRequest):
    try:
        result, status_code = replay_quarantine(quarantine_id, payload.corrected_record)
    except KeyError as exc:
        raise HTTPException(404, str(exc))
    except ValueError as exc:
        raise HTTPException(422, str(exc))
    return JSONResponse(status_code=status_code, content=result)


@app.get("/api/notifications")
def list_notifications(limit: int = Query(default=50, ge=1, le=200), offset: int = Query(default=0, ge=0)):
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT * FROM notifications ORDER BY id DESC LIMIT %s OFFSET %s", (limit, offset))
            rows = cur.fetchall()
        return {"simulated": True, "items": [{
            "id": r["id"], "incident_id": r["incident_id"], "channel": r["channel"],
            "target": r["target"], "message": r["message"], "simulated": r["simulated"],
            "created_at": jsonable(r["created_at"]),
        } for r in rows]}
    finally:
        conn.close()
