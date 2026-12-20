# DataGuard architecture

## Components and responsibilities

| Component | Responsibility |
| --- | --- |
| `app/main.py` | FastAPI REST API: dataset/rule/pipeline management, validation trigger, runs, quality report, incidents, quarantine replay, notifications, health, metrics. Pydantic request validation, identifier validation, pagination. |
| `app/quality/engine.py` | Validation orchestration: Great Expectations suite execution (serialized by an in-process lock), SQL rule checks, quarantine extraction, run/rule result persistence, incident upsert/dedup/auto-resolve, simulated notifications, metrics updates, replay logic. |
| `app/datasets/demo.py` | Idempotent creation of synthetic `data` tables, five demo datasets, their versioned rules and pipelines. |
| `app/generators/synthetic.py` | Seeded generators for demo data, acceptance corrupted records and labelled benchmark records. |
| `app/metrics.py` | Prometheus metric definitions with bounded label cardinality. |
| `app/db.py` / `migrations/001_init.sql` | PostgreSQL connections, migration application, schema definitions and partial unique indexes. |
| `airflow/dags/dataguard_dag.py` | Real Airflow DAG: five validation tasks (`customers`, `products`, `orders`, `payments`, `events`) then `dispatch_incident_notifications`; retries 1 with 5 s delay. |
| `prometheus/prometheus.yml` | Scrapes `api:8000/metrics` every 5 s. |
| `grafana/` | Provisioned Prometheus datasource and dashboard `dataguard-overview` with 10 panels. |
| `dashboard/streamlit_app.py` | Read-only operations dashboard using persisted API endpoints. |
| `scripts/run_airflow.py` | CI host script: waits for DAG readiness (basic auth), triggers a manual run, polls to completion, writes `evidence/airflow_run.json`; writes failed task logs on failure. |
| `scripts/check_persistence.py` | Verifies run/incident/quarantine/dataset state after API restart. |
| `scripts/screenshot.py` | Playwright capture of Streamlit dashboard, Grafana dashboard and Airflow DAG grid. |

## Validation flow

1. Resolve dataset (id/name/pipeline) and load active rules ordered by id.
2. Count `records_processed` from `data.<table_name>`.
3. Run Great Expectations rules in one suite via an ephemeral GX context connected to PostgreSQL with a Postgres
   table asset on schema `data`; map results back to rules. Rule errors do not abort the run: the rule result
   becomes `error` and the run status becomes `error`.
4. Evaluate SQL rule types (`freshness`, `referential`, `reconciliation`, `distribution`, `custom_check`) with
   parameterised SQL using validated identifiers.
5. Classify each rule result: `passed`; `failed` for critical failures; `warning` for non-critical failures;
   `error` for execution/build errors.
6. For row-level failures (both failed and warning), extract invalid rows into `quarantine` using the same
   deterministic predicates (e.g. `IS NULL`, duplicate group, range comparison, regex `!~`, orphan join).
7. Compute run status: `error` if any error; else `failed` if any critical failure; else `warned` if any warning;
   else `passed`. Score: average of passed=1, warning=0.5, failed/error=0 over active rules × 100 (informational).
8. Persist run and rule results. Upsert one active incident per critical failed rule fingerprint
   (`dataset:rule:critical`), increment occurrence count and last-detected time on repeats, and insert a simulated
   notification only when a new incident is created.
9. If no critical failure and no critical error, auto-resolve active incidents for the dataset with a note naming
   the validation run.
10. Commit, update Prometheus metrics and gauges (including current open/acknowledged incident count for the dataset),
    and return the run report with `critical_failures`, `warnings`, `errors`, rule versions and incident changes.

## Replay flow

`POST /api/quarantine/{id}/replay` with `corrected_record`:
1. If quarantine status is already `replayed`, return `already_replayed` (no database write).
2. Merge the original quarantined record with the corrected record; reject unknown columns or missing primary key.
3. Update the existing row by primary key or insert a new row if absent (no duplicate insert on repeat).
4. Rerun validation for the dataset. If the run status is `passed` or `warned`, mark quarantine `replayed` with the
   revalidation run id and the validation auto-resolves active incidents. Otherwise return HTTP 422
   `revalidation_failed` and leave the record quarantined.

## Why serialization exists

Great Expectations ephemeral contexts are created per validation. During early Airflow runs, concurrent validation
requests (five tasks at once) intermittently produced rule errors in GX context setup. A process-level
`threading.GX_LOCK` now serializes GX suite execution. SQL rules and DB work remain per request. At demonstration
scale (five small datasets) the added latency is under a second; a production design would use separate workers or
queue-backed validation.
