# DataGuard benchmarks

## Method

`benchmarks/run.py` creates a fresh `data.benchmark_records` table (no database primary-key constraint) and inserts
`--records` seeded synthetic rows (`--seed`, default 42). The generator injects known labelled failures:

- every 100th row pattern (slot 1): `customer_id = NULL` (label `label_missing_customer`);
- slot 2: negative `amount_cents` (`label_invalid_amount`);
- slot 3: invalid invoice format `BAD-000000i` (`label_bad_invoice_format`);
- slot 4: invalid category (`label_invalid_category`);
- slot 5: duplicate invoice equal to the previous row's invoice; both rows are labelled
  `label_duplicate_invoice`.

Five rules are registered as critical: `not_null(customer_id)`, `range(amount_cents, 1..100000)`,
`unique(invoice_no)`, `regex(invoice_no, ^INV-[0-9]{7}$)`, `accepted_values(category, A/B/C)`.
The script validates once, compares rule results and quarantine to labels, then validates a second time
(revalidation) to check idempotency.

Evaluation units:
- **Rule violation rows:** each rule's `unexpected_count` compared to the number of labelled violating rows.
- **Record:** union of distinct `record_key`s quarantined by any rule vs union of distinct labelled record IDs,
  giving record-level TP/FP/FN, precision, recall and F1.

## Measured result

GitHub-hosted Docker Compose runner, Linux x86_64, 4 CPUs, Python 3.11.18, Great Expectations 1.9.3,
SQLAlchemy 2.0.36, psycopg2 2.9.10, FastAPI 0.115.6, PostgreSQL 17. Workload: 10,000 records, seed 42,
1 repetition. Code commit `ca3144d1ff537e6fafde42f2bed0394419ee2e1c` (the JSON `environment.commit` field says
`unknown` because `SOURCE_COMMIT` was not forwarded into the container for that run; fixed in compose afterwards).

| Measurement | Value |
| --- | --- |
| Data insert duration | 0.133 s |
| Validation duration (wall, including HTTP/API) | 0.530 s |
| Validation duration reported by API (`duration_ms`) | 298 ms |
| Validation throughput | 18,857.06 records/s |
| Detection latency (trigger → response) | 0.530 s |
| Revalidation duration (wall) | 0.458 s (API-reported 252 ms) |
| Expected / detected violation rows | 600 / 600 |
| Missed / excess violation rows | 0 / 0 |
| Expected / detected distinct invalid records | 500 / 500 |
| TP / FP / FN (record level) | 500 / 0 / 0 |
| Precision / Recall / F1 (record level) | 1.000 / 1.000 / 1.000 |
| Per-rule detected (not_null, range, unique, regex, accepted_values) | 100, 100, 200, 100, 100 |
| Incidents created (first run / after revalidation) | 5 / 5 |
| Incident occurrence counts after revalidation | 2 each |
| Quarantine rows first run / distinct records | 600 / 500 |
| New quarantine rows on revalidation | 0 |
| Recovery result | Revalidation idempotent: no new incidents and no new quarantine rows |

100% detection is specific to these deterministic injected categories in this synthetic workload and is not a
claim of general accuracy. Full JSON: `benchmarks/results_10000_records.json`.

## Limitations

- Synthetic single-table workload; not production data volume, variety or concurrency.
- Single repetition; no variance or concurrent-validation timing measured. Great Expectations suites are
  serialized by a process lock, so multi-dataset throughput is lower than single-dataset validation throughput.
- Distribution and reconciliation SQL rules were exercised in acceptance, not in this benchmark workload.
- Sizes 50,000 and 100,000 are possible by changing `--records` but were not executed.
- Revalidation result is idempotency of incident/quarantine bookkeeping, not a recovery benchmark for corrected
  records (that is covered by acceptance scenario `acceptance_recover`).
