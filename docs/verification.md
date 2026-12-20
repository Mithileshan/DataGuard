# DataGuard verification

## Verification environment

GitHub Actions `ubuntu-latest` (4 CPUs, ~16 GB RAM) with Docker Compose:
`postgres:17-alpine`, `prom/prometheus:v3.1.0`, `grafana/grafana:11.4.0`,
`apache/airflow:2.10.5-python3.11`, and the DataGuard API image (Python 3.11, FastAPI 0.115.6,
Great Expectations 1.9.3, SQLAlchemy 2.0.36, psycopg2-binary 2.9.10). Local Docker is unavailable on the Windows
development machine, so all infrastructure checks run in GitHub-hosted CI.

## CI workflow (`.github/workflows/ci.yml`)

1. Build API, dashboard and Airflow images.
2. Start PostgreSQL, API, Prometheus, Grafana, dashboard and Airflow (worker timeout 60 min).
3. Unit tests: `docker compose exec -T api python -m pytest tests/unit -q` — 9 passed.
4. Acceptance: `docker compose exec -T api python -m tests.acceptance.acceptance` — 37 checks, all passed.
5. Benchmark: `docker compose exec -T api python -m benchmarks.run --records 10000 --seed 42`.
6. Host Python 3.12: install `requests==2.32.3`, `playwright==1.49.0`; run `python scripts/run_airflow.py`
   (real Airflow REST trigger and polling).
7. Playwright captures Streamlit dashboard, Grafana dashboard (Prometheus-backed) and Airflow DAG grid.
8. `docker compose restart api`, then `python scripts/check_persistence.py` verifies persisted state.
9. Upload `dataguard-evidence` artifact; collect container logs on failure.

## Acceptance results at commit `250f97d099d13cc3fe75b544e71f5c2fbdbc07b6` (CI run 50581969577)

All 37 checks passed (`docs/evidence/acceptance.json`). Highlights:

| Area | Verified behavior |
| --- | --- |
| Healthy dataset | `acceptance_healthy` passed with score 100 |
| Schema change | added column detected as critical `h_schema` failure and incident; after column drop, validation passed and incident auto-resolved |
| Missing values | `bad_missing` null `customer_id` failed `not_null` (unexpected 1) |
| Duplicate primary keys | duplicate `record_id='a001'` on `acceptance_records` failed `unique` (2 duplicate rows) |
| Duplicate invoice | `bad_duplicate` sharing `AC-0001` failed `unique(invoice_no)` (unexpected 2) |
| Invalid range | `bad_range` amount -50 failed `range` |
| Invalid format | `bad_format` ref_code failed `regex` |
| Broken foreign key | `bad_fk` customer `c_missing` failed `referential` (orphans 1) |
| Accepted values | `warn_category` failed accepted values as `warning`, not `failed` |
| Warning handling | 4-rule run with one warning gave status `warned`, score 87.5, zero incidents; warning rows quarantined |
| Critical incidents | each critical failed rule created exactly one incident; warning rule created none |
| Deduplication | repeated validation kept 1 incident per rule and incremented occurrence count; repeat run created 0 new incidents |
| Concurrent validation | two parallel critical validations both returned 200, recorded no error runs and shared one active incident with occurrence count 2 |
| Concurrent rule update | two parallel updates allocated unique versions 2 and 3, with exactly one active rule |
| Stale data | 3-day-old timestamp failed freshness with observed age > 3600 s; incident acknowledge/resolve/revalidate worked; revalidation created a new incident after resolution |
| Distribution change | +400 mean shift gave z-score > 3, status `warning` with no incident; restore passed |
| Volume change | deleting 20 of 100 rows failed `row_count` critical and created an incident |
| Quarantine metadata | reasons, record keys, rule version and source table metadata present; expected (rule, record_key) pairs all present |
| Recovery/replay | corrected `bad1` amount 250 replayed: revalidation passed, incident resolved, quarantine `replayed`, single row; repeat replay returned `already_replayed` with no duplicate |
| Rule versioning | updating `rec_amount_range` created version 2, deactivated version 1, result recorded rule_version 2 |
| Pipelines | pipeline registered and run via `pipeline_id`; pipeline id recorded in run |
| Demo datasets | all five demo datasets validated with no critical failures |
| Metrics/report | Prometheus text contains all eight DataGuard metrics; quality report surfaces 11 datasets, 9 open incidents (at that point), critical failures and scores |
| Notifications | simulated local notifications recorded (`simulated=true`) |

Pre-restart counts from acceptance evidence: 12 datasets, 24 runs, 13 incidents, 12 quarantine rows.

## Benchmark result

At code commit `250f97d099d13cc3fe75b544e71f5c2fbdbc07b6` (`benchmarks/results_10000_records.json`): 10,000
records, 5 rules, validation wall 0.258 s (38,688 records/s; API-reported 118 ms), revalidation 0.244 s,
600/600 expected violation rows and 500/500 distinct invalid records detected, record-level precision/recall/F1
= 1.000, 5 incidents (occurrences 2 after revalidation), 600 quarantine rows (500 distinct, 0 new on
revalidation). The JSON `environment.commit` matches `250f97d`; one repetition only.

## Airflow result

Manual DAG run `manual__2026-12-20T00:50:34.972563+00:00` succeeded in 6.33 s, all 6 tasks success on try 1
(`docs/evidence/airflow_run.json`). The scheduler also executes the daily schedule independently of manual runs.

## Persistence result

After `docker compose restart api`, `scripts/check_persistence.py` passed 8/8 checks: sample run, incident and
quarantine record survived; persisted runs, incidents, quarantine rows and dataset counts remained and are
recorded in `docs/evidence/persistence.json`.

## Evidence artifacts

- `docs/evidence/acceptance.json`, `benchmark.json`, `airflow_run.json`, `persistence.json`,
  `incident_notification_dispatch.json`
- `benchmarks/results_10000_records.json`
- `docs/screenshots/dataguard_dashboard.png`, `grafana_dashboard.png`, `airflow_dag_runs.png`

## Known verification limits

- Local Docker/Windows execution unavailable; checks run on GitHub-hosted Linux.
- Grafana panel data reflects Prometheus scrape interval (5 s) and process lifetime; screenshots were captured
  after acceptance, benchmark and Airflow runs.
- No hosted/paid LLM, cloud monitoring or external notification service was tested.
- Distribution detection is a documented statistical threshold, not ML anomaly detection.
