# Great Expectations integration

DataGuard executes real Great Expectations 1.9.3 validations against PostgreSQL in ephemeral context mode
(`gx.get_context(mode="ephemeral")`) for every applicable rule. No `.gx` directory is persisted in the
repository; suites are built from the versioned rule configuration stored in the `rules` table, validated
through a Postgres table asset (`schema_name="data"`), and the validation results are persisted by DataGuard
in `rule_results` (unexpected counts, observed values, expectation type, partial unexpected examples).

The SQL-backed rule types (`freshness`, `referential`, `reconciliation`, `distribution`, `custom_check`)
are evaluated with parameterised SQL in `app/quality/engine.py` because Great Expectations does not provide
equivalent parameterised cross-table checks for those cases in ephemeral mode.

| DataGuard rule_type | Evaluation | Great Expectations expectation |
| --- | --- | --- |
| `not_null` | Great Expectations | `ExpectColumnValuesToNotBeNull` |
| `null_percent` | Great Expectations (`mostly = 1 - max_null_percent/100`) | `ExpectColumnValuesToNotBeNull(mostly=...)` |
| `unique` | Great Expectations | `ExpectColumnValuesToBeUnique` |
| `accepted_values` | Great Expectations | `ExpectColumnValuesToBeInSet` |
| `range` | Great Expectations | `ExpectColumnValuesToBeBetween` |
| `regex` | Great Expectations | `ExpectColumnValuesToMatchRegex` |
| `schema_columns` | Great Expectations | `ExpectTableColumnsToMatchSet(exact_match=True)` |
| `row_count` | Great Expectations | `ExpectTableRowCountToBeBetween` |
| `freshness` | Parameterised SQL | n/a |
| `referential` | Parameterised SQL | n/a |
| `reconciliation` | Parameterised SQL | n/a |
| `distribution` | Parameterised SQL (z-score of column mean vs stored baseline) | n/a |
| `custom_check` | Parameterised SQL from a fixed registry | n/a |

## Distribution change method

The `distribution` rule compares the current non-null column mean with a stored baseline
(`baseline_mean`, `baseline_std`) using `z = |mean - baseline_mean| / baseline_std` and a configurable
`z_threshold` with a minimum sample size (`min_samples`, default 30 non-null values). This is a documented
statistical threshold check, not machine-learning anomaly detection. Its limitations: the baseline is
static configuration, it assumes the baseline standard deviation is a valid scale estimate, and it is
sensitive to sample size and non-normal distributions.
