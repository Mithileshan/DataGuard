# DataGuard data model

## Schemas and databases

- `dataguard` database: application tables in schema `public`; monitored tables in schema `data`.
- `dataguard_airflow` database: Airflow 2.10.5 metadata, created by `scripts/init-db.sql` during PostgreSQL
  first-start initialization.

## Application tables

### `datasets`
`id`, `name` (unique), `table_name`, `primary_key`, `description`, `owner`, `freshness_column`,
`freshness_seconds`, `expected_columns` JSONB, `created_at`.

### `rules`
`id`, `dataset_id` FK, `name`, `rule_type`, `column_name`, `config` JSONB, `severity` (`critical`/`warning`),
`version`, `active`, `created_at`; unique `(dataset_id, name, version)`. Creating a rule with an existing name
increments `version` and deactivates older active versions.

Rule types and required config:
- GX-backed: `not_null` (column); `null_percent` (`max_null_percent`); `unique` (column);
  `accepted_values` (`values`); `range` (`min_value`/`max_value`); `regex` (`pattern`); `schema_columns`
  (`columns`); `row_count` (`min_value`/`max_value`).
- SQL-backed: `freshness` (`max_age_seconds`, column); `referential` (`ref_table`, `ref_column`, column);
  `reconciliation` (`right_table`, `right_column`, `method` sum/count, `tolerance`, column);
  `distribution` (`baseline_mean`, `baseline_std`, `z_threshold`, `min_samples`, column);
  `custom_check` (`check` from fixed registry).

### `pipelines`
`id`, `name` (unique), `dataset_id` FK, `schedule_seconds`, `freshness_seconds`, `created_at`.

### `runs`
`id`, `run_id` (unique), `dataset_id`, `pipeline_id`, `status`, `quality_score`, `records_processed`,
`records_rejected` (distinct record keys that failed a rule in this run), `started_at`, `finished_at`,
`duration_ms`, `rule_version_set` JSONB, `details` JSONB.

### `rule_results`
`id`, `run_id` FK, `rule_id`, `rule_name`, `rule_type`, `column_name`, `severity`, `rule_version`, `status`
(`passed`/`warning`/`failed`/`error`), `success`, `unexpected_count`, `observed_value` JSONB, `details` JSONB,
`duration_ms`.

### `incidents`
`id`, `fingerprint` (`dataset:rule:critical`), `dataset_id`, `pipeline_id`, `rule_name`, `severity`, `status`
(`open`/`acknowledged`/`resolved`), `title`, `details` JSONB, `occurrence_count`, `first_detected_at`,
`last_detected_at`, `acknowledged_at`, `acknowledged_by`, `resolved_at`, `resolution_note`.
Partial unique index `incidents_active_uniq(fingerprint) WHERE status IN ('open','acknowledged')` prevents
uncontrolled duplicate active incidents.

### `quarantine`
`id`, `dataset_id`, `run_id`, `rule_name`, `reason`, `record_key`, `record` JSONB, `source_metadata` JSONB,
`rule_version`, `status` (`quarantined`/`replayed`), `created_at`, `replayed_at`, `revalidation_run_id`.
Partial unique index `quarantine_active_uniq(dataset_id, record_key, rule_name) WHERE status='quarantined'`
prevents repeated validations from duplicating active quarantine entries.

### `notifications`
`id`, `incident_id` FK, `channel` (`local-log`), `target` (`data-ops`), `message`, `simulated` (true), `created_at`.

## Synthetic monitored tables (`data` schema)

| Table | Primary key | Columns |
| --- | --- | --- |
| `customers` | `customer_id` | customer_id, name, email, region, segment, updated_at |
| `products` | `product_id` | product_id, name, category, unit_price_cents, active, updated_at |
| `orders` | `order_id` | order_id, customer_id, order_date, updated_at, amount_cents, status, invoice_number, coupon_code |
| `payments` | `payment_id` | payment_id, order_id, amount_cents, currency, payment_date, status |
| `events` | `event_id` | event_id, event_type, event_time, customer_id, schema_version |

Acceptance and benchmark tests create additional prefixed tables (`acceptance_*`, `benchmark_records`) with
controlled corruptions. `acceptance_records` intentionally has no database primary-key constraint to demonstrate
primary-key duplicate detection on landing-style tables.

## Quality score

Per rule: passed = 1, warning = 0.5, failed or error = 0. Dataset score = mean × 100, rounded to 2 decimals.
Run status overrides the score: any critical failed rule sets `failed`, which is always reported separately in
`critical_failures`; the score never hides critical failures.
