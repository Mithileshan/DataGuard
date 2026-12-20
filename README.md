# DataGuard — Data Quality, Incident & Pipeline Observability Platform

DataGuard is a configurable data reliability platform for synthetic pipelines. It validates registered datasets
with real Great Expectations 1.9.3 suites plus deterministic SQL checks, stores run/rule history in PostgreSQL 17,
detects critical failures into deduplicated incidents, quarantines invalid records for controlled correction and
replay, exposes Prometheus metrics with provisioned Grafana dashboards, and runs real Airflow DAG validation jobs.

**Status:** Implemented and verified on GitHub-hosted CI with real PostgreSQL, Great Expectations, Airflow 2.10.5,
Prometheus v3.1.0, Grafana 11.4.0 and FastAPI. All datasets are synthetic. Latest code commit verified:
`ca3144d1ff537e6fafde42f2bed0394419ee2e1c` (CI run 50561346903 success).

## Business problem

Downstream analytics and reporting fail silently when source data becomes stale, malformed, duplicated or out of
range. Teams need automated checks with clear pass/warning/failure states, history, incidents that do not spam
duplicates, quarantine instead of silent drops, and observability that shows real pipeline health.

## Engineering objectives

- Execute genuine Great Expectations validations against PostgreSQL tables (not custom-only substitutes).
- Versioned, configurable rules with severity levels and bounded quality scores that never hide critical failures.
- Pipeline registration and run history (duration, records processed/rejected, status, freshness).
- Incident lifecycle: creation, deduplication, acknowledgement, resolution, revalidation.
- Quarantine with failure reasons, source metadata, rule version, safe inspection, correction, replay and revalidation.
- Real Prometheus metrics with bounded label cardinality and provisioned Grafana dashboards.
- Real Airflow orchestration of validation runs and simulated local notifications.
- Deterministic labelled acceptance and benchmark evidence, including precision/recall/F1.

## Implemented features

- FastAPI REST API with Pydantic validation, pagination, error handling and OpenAPI docs (`/docs`).
- Dataset registration, rule management with versioning (new version deactivates the previous active rule),
  pipeline registration, validation execution, run history, quality report, incidents, quarantine, replay, health,
  metrics and notifications.
- Rule types: `not_null`, `null_percent` (Great Expectations `mostly`), `unique`, `accepted_values`, `range`,
  `regex`, `schema_columns`, `row_count` via Great Expectations; `freshness`, `referential`, `reconciliation`,
  `distribution` (z-score of column mean vs stored baseline) and `custom_check` (fixed SQL registry) via
  parameterised SQL. See `great_expectations/README.md`.
- Row-level rule failures extract matching rows into `quarantine` with reason, full record JSON, primary key,
  table metadata, rule name/version and run id; repeated runs do not duplicate active quarantine entries.
- Critical failures create or update one active incident per `(dataset, rule, critical)` fingerprint
  (occurrence count and last-detected timestamp update instead of creating duplicates). Warnings never create
  incidents. Passing all critical rules on a later validation auto-resolves active incidents.
- New incidents write simulated local notifications to the `notifications` table (`simulated=true`); no external
  messages are sent. The Airflow DAG writes an incident/notification dispatch report as evidence.
- Quality score per dataset: `passed = 1`, `warning = 0.5`, `failed/error = 0`, averaged over active rules × 100
  (warning-only 4-rule run with one warning scores 87.5). The score is informational; `critical_failures` and
  `latest_status` always surface critical problems separately.
- Prometheus metrics (bounded labels `dataset`, bounded `rule_type`, `status`, `severity`, `column` for freshness):
  `dataguard_validation_runs_total`, `dataguard_rule_results_total`, `dataguard_quality_score`,
  `dataguard_quarantined_records_total`, `dataguard_incidents_open`, `dataguard_freshness_seconds`,
  `dataguard_validation_duration_seconds`, `dataguard_pipeline_last_success_timestamp`.
- Provisioned Grafana dashboard (10 panels) using Prometheus as datasource; Streamlit dashboard over persisted
  API state; Airflow DAG `dataguard_quality_pipeline`.
- Structured rule/result persistence with SQL migrations (`migrations/001_init.sql`).

## Technology stack

| Component | Version | Role |
| --- | --- | --- |
| Python | 3.11 | API, engine, tests, benchmark, dashboard |
| FastAPI / Uvicorn / Pydantic | 0.115.6 / 0.34.0 / 2.10.4 | REST API |
| PostgreSQL | 17-alpine | App metadata, quality results, incidents, quarantine, data tables |
| Great Expectations | 1.9.3 | Real expectation suites on PostgreSQL (ephemeral context) |
| SQLAlchemy | 2.0.36 | GX Postgres datasource connection |
| Prometheus | prom/prometheus:v3.1.0 | Scrapes `api:8000/metrics` |
| Grafana | grafana/grafana:11.4.0 | Provisioned dashboard |
| Apache Airflow | apache/airflow:2.10.5-python3.11 | Orchestrates validation runs + dispatch task |
| Streamlit | 1.41.1 | Operations dashboard |
| Docker Compose, pytest, GitHub Actions | pinned images / 8.3.4 | Verification and delivery |

Resume reconciliation: the resume names **CloudWatch**; this implementation uses **Prometheus + Grafana** with
local simulated notifications because no AWS account is used. The resume update proposes accurate wording.

## Architecture

```text
Synthetic tables (data schema) ──► DataGuard API (FastAPI)
                                      │
                        ┌─────────────┴──────────────┐
                        ▼                            ▼
              Great Expectations 1.9.3         SQL rule checks
              (not_null, unique, range,    (freshness, referential,
               regex, accepted_values,      reconciliation, distribution,
               schema_columns, row_count)   custom_check)
                        │                            │
                        └─────────────┬──────────────┘
                                      ▼
                     PostgreSQL: runs · rule_results · incidents
                     quarantine · notifications · datasets · rules · pipelines
                                      │
              ┌───────────────────────┼────────────────────────┐
              ▼                       ▼                        ▼
      Prometheus scrape        Streamlit dashboard       Airflow DAG
      /metrics (bounded)       (persisted API state)     (validate → dispatch)
              │
              ▼
      Grafana provisioned dashboard
```

See [docs/architecture.md](docs/architecture.md).

## Data flow

1. Datasets are registered with table name, primary key, owner and freshness metadata.
2. Versioned rules are attached. Great Expectations expectations are built from rule configuration at validation time.
3. `POST /api/validate` (API, Airflow or replay) evaluates all active rules, extracts quarantine rows for row-level
   failures, writes `runs`/`rule_results`, upserts incidents and notifications, and updates Prometheus metrics.
4. Prometheus scrapes `/metrics`; Grafana renders the provisioned dashboard; Streamlit reads persisted API endpoints.
5. Operators inspect quarantine records, apply a corrected record through `POST /api/quarantine/{id}/replay`,
   which updates/inserts the business row with duplicate replay protection and reruns validation.

## Repository structure

```text
app/
  main.py                 FastAPI routes, request validation, response shaping
  config.py, db.py        environment config, PostgreSQL connections, migrations
  metrics.py              Prometheus metrics
  quality/engine.py       GX suite execution, SQL checks, incidence/quarantine/replay logic
  datasets/demo.py        idempotent synthetic demo tables, datasets, rules, pipelines
  generators/synthetic.py seeded demo/acceptance/benchmark data + labelled failures
great_expectations/       mapping documentation and distribution statistical method
migrations/001_init.sql   PostgreSQL schema
airflow/dags/             real Airflow DAG
prometheus/               scrape configuration
grafana/                  datasource/dashboard provisioning + dashboard JSON
dashboard/                Streamlit dashboard and Dockerfile
scripts/                  init DB, Airflow init, DAG trigger, persistence check, screenshots
tests/unit/               pytest unit tests (rule building, identifiers, generators)
tests/acceptance/         35-check end-to-end acceptance against real stack
benchmarks/               labelled 10k-record benchmark (precision/recall/F1)
docs/                     architecture, data model, verification, benchmarks, security
```

## Setup instructions

Requires Docker Compose v2 (CI uses GitHub-hosted ubuntu-latest; local Docker is unavailable on the Windows
development machine). All credentials are local demonstration values; see `.env.example`.

```bash
docker compose build
docker compose up -d
# API docs http://127.0.0.1:18000/docs · dashboard http://127.0.0.1:18503
# Prometheus http://127.0.0.1:19090 · Grafana http://127.0.0.1:13000 (anonymous viewer enabled)
# Airflow http://127.0.0.1:18081 (admin / dataguard-admin-2026)
```

On startup the API applies migrations and seeds five synthetic demo datasets (`customers`, `products`, `orders`,
`payments`, `events`) idempotently.

## Pipeline execution instructions

```bash
# validate one dataset with Great Expectations + SQL checks
curl -X POST http://127.0.0.1:18000/api/validate -H "Content-Type: application/json" -d '{"dataset":"orders"}'

# page through a run
curl http://127.0.0.1:18000/api/quality/report

# run unit tests, acceptance and benchmark inside the API container
docker compose exec -T api python -m pytest tests/unit -q
docker compose exec -T api python -m tests.acceptance.acceptance
docker compose exec -T api python -m benchmarks.run --records 10000 --seed 42
```

Airflow trigger (CI host): `python scripts/run_airflow.py` triggers `dataguard_quality_pipeline` through the REST
API and writes `evidence/airflow_run.json`.

## Database or storage design

PostgreSQL 17 databases: `dataguard` (application + synthetic `data` schema tables) and `dataguard_airflow`
(Airflow metadata, created by `scripts/init-db.sql`).

| Table | Purpose / key fields |
| --- | --- |
| `datasets` | registered dataset: name (unique), `table_name` in schema `data`, `primary_key`, owner, freshness metadata |
| `rules` | versioned rules: `(dataset_id, name, version)` unique, `rule_type`, `column_name`, `config` JSONB, `severity` critical/warning, `active` |
| `pipelines` | pipeline registration: name (unique), dataset, schedule/freshness seconds |
| `runs` | validation runs: `run_id` unique, dataset, pipeline, status (`passed/warned/failed/error`), `quality_score`, records processed/rejected, timestamps, duration, rule version set |
| `rule_results` | per-rule result, observed value, unexpected count, details, duration |
| `incidents` | `fingerprint`, dataset, rule, severity, status open/acknowledged/resolved, occurrence count, first/last detected, ack/resolve metadata; partial unique index on active fingerprints |
| `quarantine` | invalid record JSON, key, reason, rule name/version, metadata, status quarantined/replayed; partial unique index on active `(dataset_id, record_key, rule_name)` |
| `notifications` | simulated local notification per new incident (`simulated=true`) |

Synthetic demo tables: `data.customers`, `data.products`, `data.orders`, `data.payments`, `data.events`.
See [docs/data-model.md](docs/data-model.md).

### API summary

`GET /health`, `GET /metrics`; `POST/GET /api/datasets`, `GET /api/datasets/{id}`;
`POST/GET /api/datasets/{id}/rules` (`include_versions`); `POST/GET /api/pipelines`;
`POST /api/validate`; `GET /api/runs`, `GET /api/runs/{run_id}`; `GET /api/quality/report`;
`GET /api/incidents`, `GET /api/incidents/{id}`, `POST /api/incidents/{id}/acknowledge`,
`POST /api/incidents/{id}/resolve`, `POST /api/incidents/{id}/revalidate`;
`GET /api/quarantine`, `POST /api/quarantine/{id}/replay`; `GET /api/notifications`.
Pagination uses `limit` (1–200) and `offset`; full schema at `/docs`.

## Testing instructions

- Unit tests: `pytest tests/unit -q` — 9 tests for Great Expectations expectation construction (including
  `null_percent` → `mostly` translation and table-level expectations), identifier safety, JSON conversion,
  generator label consistency and seeded demo dataset invariants.
- Acceptance: `python -m tests.acceptance.acceptance` — 35 checks, all passed in CI at `ca3144d`. It verifies:
  healthy dataset pass; schema-column addition detected and auto-resolved after restore; missing values, duplicate
  primary keys, duplicate invoice, invalid range/regex/accepted values, broken foreign key; warning severity stays
  warning (score 87.5) and does not create incidents; critical failures create one incident per rule; duplicate
  incident suppression increments occurrence count; stale dataset freshness violation (>3600 s) plus incident
  acknowledge/resolve/revalidate; distribution shift detected as warning (z-score > 3) but row-count drop is a
  critical incident; quarantine reasons/rule version/source metadata; corrected record replay passes
  revalidation, resolves the incident, marks quarantine replayed and blocks duplicate replay; rule versioning;
  pipeline registration/execution; demo datasets pass; Prometheus metrics exposed; quality report uses persisted
  results; simulated notifications recorded. Evidence: `docs/evidence/acceptance.json`.
- Airflow: manual DAG run succeeded (6/6 tasks) at `ca3144d`, 6.33 s (`docs/evidence/airflow_run.json`).
- Persistence: after `docker compose restart api`, all sampled runs/incidents/quarantine and counts survived
  (`docs/evidence/persistence.json`, 8/8 checks).

## Actual benchmark results

GitHub-hosted Docker Compose runner, 10,000 synthetic records (seed 42), labels inject five failure types
(100 missing customer, 100 invalid amount, 200 duplicate-invoice rows, 100 bad invoice format, 100 invalid
category → 600 rule-violation rows, 500 distinct invalid records), single repetition. Measured inside the API
container at code commit `ca3144d1ff537e6fafde42f2bed0394419ee2e1c`; the JSON environment `commit` field reads
`unknown` because `SOURCE_COMMIT` was not forwarded into the container in that run (fixed afterwards by adding it
to the API environment).

| Measurement | Result |
| --- | --- |
| Evaluation unit | record (union of rows flagged by any rule) and per-rule violation rows |
| Data insert duration | 0.133 s |
| Validation duration (wall) | 0.530 s (API-reported 298 ms) |
| Validation throughput | 18,857 records/s |
| Detection latency | 0.530 s |
| Revalidation duration (second run) | 0.458 s (API-reported 252 ms) |
| Expected / detected violation rows | 600 / 600 (missed 0, excess 0) |
| Expected / detected distinct invalid records | 500 / 500 |
| True positives / false positives / false negatives | 500 / 0 / 0 |
| Precision / Recall / F1 (record level) | 1.000 / 1.000 / 1.000 |
| Per-rule detected counts (not_null / range / unique / regex / accepted_values) | 100 / 100 / 200 / 100 / 100 (all match labels) |
| Incidents created (first run / after revalidation) | 5 / 5 (occurrence counts 2 each, no duplicates) |
| Quarantine rows / distinct records | 600 / 500; 0 new on revalidation |
| Recovery result | Revalidation idempotent: no new incidents, no new quarantine rows |

100% detection applies only to these deterministic injected categories in this synthetic workload; it is not a
claim of universal accuracy. Full JSON: `benchmarks/results_10000_records.json`; method and limitations in
[docs/benchmarks.md](docs/benchmarks.md).

## Failure recovery procedures

- **API restart:** all state is in PostgreSQL; migrations are idempotent; demo seed only inserts when tables are
  empty and datasets/rules are missing. Persistence verified across `docker compose restart api`.
- **Invalid records:** quarantined with reason and metadata instead of being discarded. Fix the source or submit
  a corrected record via `POST /api/quarantine/{id}/replay`; DataGuard upserts by primary key, revalidates, marks
  the quarantine record `replayed` only when the dataset passes/warns, and returns `already_replayed` on repeats.
- **Incident handling:** acknowledge then resolve through API; `POST /api/incidents/{id}/revalidate` reruns
  validation and auto-resolves active incidents when critical rules pass.
- **Duplicate failure storms:** active incidents are keyed by fingerprint; repeats only increment occurrence count.
- **Rule change:** posting a rule with an existing name creates the next version and deactivates the old one;
  history stays queryable and run results record rule versions.
- **Redis not applicable** to DataGuard. Airflow metadata is in a separate database; container logs and
  `evidence/` artifacts capture diagnostics.

## Security considerations

- Demonstration trust boundary: local Compose services bound to `127.0.0.1`, demonstration database credentials
  in Compose (replace via environment for any shared use), Airflow admin demonstration password, Grafana
  anonymous viewer enabled for screenshots, and synthetic data only. This is not hardened for untrusted networks.
- No real credentials are committed; `.env.example` holds local values only; `.env` is gitignored.
- All SQL identifiers (table, column, reference table/column) are validated against `^[a-z_][a-z0-9_]{0,62}$`
  and parameterised values are used for quarantine extraction; custom checks come from a fixed registry.
- Notifications are stored locally (`simulated=true`); no external messages are sent.
- Dependency and container-image scanning is not configured for DataGuard; this is a documented limitation. See
  [docs/security.md](docs/security.md).

## Known limitations

- Statistical drift uses a static stored baseline mean/std and z-score of the mean; it is not machine-learning
  anomaly detection. Distribution violation status is threshold-based and sensitive to sample size/distribution.
- Quality score is a simple unweighted rule average and informational; health decisions must use critical failures.
- Rate limiting/authentication for the DataGuard API is not implemented; intended for a private network/local demo.
- Prometheus metrics reset on API container restart (in-process default registry); persisted history remains in
  PostgreSQL and dashboards re-read API data.
- Airflow scheduled daily run can execute automatically in addition to manual triggers.
- Great Expectations ephemeral suites are serialized with an in-process lock; concurrent validation of multiple
  datasets is serialized inside one API worker (fine for demonstration scale; use workers/queue for scale).
- Benchmark precision/recall/F1 is measured on one seeded 10k synthetic dataset and one repetition.
- Grafana dashboard shows metrics since process start; it does not query PostgreSQL history.
- No Snowflake or CloudWatch integration; see resume reconciliation in the parent portfolio reports.

## Demonstration screenshots

![DataGuard Streamlit dashboard](docs/screenshots/dataguard_dashboard.png)

![Grafana dashboard backed by Prometheus](docs/screenshots/grafana_dashboard.png)

![Airflow DAG grid for dataguard_quality_pipeline](docs/screenshots/airflow_dag_runs.png)

Captured by `scripts/screenshot.py` from the running Compose stack during CI.

## Documentation

- [docs/architecture.md](docs/architecture.md)
- [docs/data-model.md](docs/data-model.md)
- [docs/verification.md](docs/verification.md)
- [docs/benchmarks.md](docs/benchmarks.md)
- [docs/security.md](docs/security.md)
- [great_expectations/README.md](great_expectations/README.md)

GitHub: https://github.com/Mithileshan/DataGuard
