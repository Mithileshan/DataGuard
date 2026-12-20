"""Unit tests for DataGuard deterministic components (no database required)."""
from datetime import datetime, timezone
from decimal import Decimal
import re

import pytest

from app.generators.synthetic import generate_benchmark, generate_demo
from app.quality.engine import assert_identifier, build_expectation, jsonable


def rule(rule_type, column=None, config=None, rule_id=1, version=1):
    return {
        "id": rule_id, "name": f"rule_{rule_type}", "rule_type": rule_type,
        "column_name": column, "config": config or {}, "severity": "critical", "version": version,
    }


def test_build_expectation_not_null_and_meta():
    expectation = build_expectation(rule("not_null", "customer_id"))
    assert expectation.column == "customer_id"
    assert expectation.meta["rule_id"] == 1
    assert expectation.meta["rule_version"] == 1


def test_build_expectation_null_percent_translates_mostly():
    expectation = build_expectation(rule("null_percent", "coupon_code", {"max_null_percent": 20}))
    assert pytest.approx(expectation.mostly, abs=1e-6) == 0.8


def test_build_expectation_unique_accepted_range_regex():
    assert build_expectation(rule("unique", "invoice_no")).column == "invoice_no"
    accepted = build_expectation(rule("accepted_values", "category", {"values": ["A", "B"]}))
    assert accepted.value_set == ["A", "B"]
    ranged = build_expectation(rule("range", "amount_cents", {"min_value": 1, "max_value": 10}))
    assert ranged.min_value == 1 and ranged.max_value == 10
    ranged_one_sided = build_expectation(rule("range", "amount_cents", {"min_value": 1}))
    assert ranged_one_sided.min_value == 1
    regex = build_expectation(rule("regex", "invoice_no", {"pattern": "^INV-[0-9]{4}$"}))
    assert regex.regex == "^INV-[0-9]{4}$"


def test_build_expectation_table_level():
    schema = build_expectation(rule("schema_columns", config={"columns": ["a", "b"]}))
    assert schema.column_set == ["a", "b"] and schema.exact_match is True
    count = build_expectation(rule("row_count", config={"min_value": 1, "max_value": 100}))
    assert count.min_value == 1 and count.max_value == 100


def test_build_expectation_rejects_sql_types():
    with pytest.raises(ValueError):
        build_expectation(rule("freshness", "updated_at", {"max_age_seconds": 60}))


def test_assert_identifier_blocks_unsafe_sql_identifiers():
    assert assert_identifier("orders") == "orders"
    for bad in ("Orders", "orders; DROP TABLE x", "1table", "", "order-name", None):
        with pytest.raises(ValueError):
            assert_identifier(bad)


def test_jsonable_handles_database_types():
    value = jsonable({
        "amount": Decimal("12.50"),
        "when": datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc),
        "rows": [Decimal("1.5"), None, True],
    })
    assert value["amount"] == 12.5
    assert value["when"].startswith("2026-01-02T03:04:05")
    assert value["rows"] == [1.5, None, True]


def test_benchmark_generator_labels_match_violations():
    rows, labels = generate_benchmark(2000, seed=42)
    assert len(rows) == 2000
    missing = {r["record_id"] for r in rows if r["customer_id"] is None}
    invalid_amount = {r["record_id"] for r in rows if r["amount_cents"] <= 0}
    bad_format = {r["record_id"] for r in rows
                  if not re.match(r"^INV-[0-9]{7}$", r["invoice_no"])}
    bad_category = {r["record_id"] for r in rows if r["category"] not in ("A", "B", "C")}
    assert set(labels["label_missing_customer"]) == missing
    assert set(labels["label_invalid_amount"]) == invalid_amount
    assert set(labels["label_bad_invoice_format"]) == bad_format
    assert set(labels["label_invalid_category"]) == bad_category
    invoice_counts = {}
    for row in rows:
        invoice_counts[row["invoice_no"]] = invoice_counts.get(row["invoice_no"], 0) + 1
    duplicates = {
        row["record_id"] for row in rows if invoice_counts[row["invoice_no"]] > 1
    }
    assert set(labels["label_duplicate_invoice"]) == duplicates
    # Each failure category appears for 1/100 of the records (duplicate pairs count both rows).
    assert len(missing) == 20 and len(invalid_amount) == 20 and len(bad_format) == 20
    assert len(bad_category) == 20 and len(duplicates) == 40


def test_demo_generator_is_seeded_and_complete():
    first = generate_demo(seed=42)
    second = generate_demo(seed=42)
    for table in ("customers", "products", "orders", "payments", "events"):
        assert len(first[table]) == len(second[table])
    assert len(first["customers"]) == 40 and len(first["orders"]) == 80
    assert sum(o["amount_cents"] for o in first["orders"]) == sum(
        p["amount_cents"] for p in first["payments"])
    order_ids = {o["order_id"] for o in first["orders"]}
    assert all(p["order_id"] in order_ids for p in first["payments"])
