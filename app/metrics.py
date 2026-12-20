from prometheus_client import Counter, Gauge, Histogram

runs_total = Counter(
    "dataguard_validation_runs_total",
    "Completed DataGuard validation runs",
    ["dataset", "status"],
)
rule_results_total = Counter(
    "dataguard_rule_results_total",
    "Rule results by dataset, type, status and severity",
    ["dataset", "rule_type", "status", "severity"],
)
quality_score = Gauge(
    "dataguard_quality_score",
    "Latest dataset quality score (0-100, informational; critical failures override health)",
    ["dataset"],
)
quarantined_total = Counter(
    "dataguard_quarantined_records_total",
    "Invalid records identified and quarantined by validations",
    ["dataset"],
)
incidents_open = Gauge(
    "dataguard_incidents_open",
    "Open or acknowledged incidents for a dataset",
    ["dataset", "severity"],
)
freshness_seconds = Gauge(
    "dataguard_freshness_seconds",
    "Observed age of the freshness column in seconds",
    ["dataset", "column"],
)
validation_duration = Histogram(
    "dataguard_validation_duration_seconds",
    "Dataset validation duration in seconds",
    ["dataset"],
)
pipeline_last_success = Gauge(
    "dataguard_pipeline_last_success_timestamp",
    "Unix timestamp of the last non-failing validation (passed or warned)",
    ["dataset"],
)
