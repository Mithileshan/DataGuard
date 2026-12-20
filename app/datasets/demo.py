"""Create synthetic data tables and register demo datasets, rules and pipelines (idempotent)."""
from app.db import connect
from app.generators.synthetic import generate_demo

DATA_DDL = """
CREATE SCHEMA IF NOT EXISTS data;
CREATE TABLE IF NOT EXISTS data.customers (
    customer_id TEXT PRIMARY KEY, name TEXT, email TEXT, region TEXT, segment TEXT,
    updated_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS data.products (
    product_id TEXT PRIMARY KEY, name TEXT, category TEXT, unit_price_cents INTEGER,
    active BOOLEAN, updated_at TIMESTAMPTZ
);
CREATE TABLE IF NOT EXISTS data.orders (
    order_id TEXT PRIMARY KEY, customer_id TEXT, order_date TIMESTAMPTZ, updated_at TIMESTAMPTZ,
    amount_cents INTEGER, status TEXT, invoice_number TEXT, coupon_code TEXT
);
CREATE TABLE IF NOT EXISTS data.payments (
    payment_id TEXT PRIMARY KEY, order_id TEXT, amount_cents INTEGER, currency TEXT,
    payment_date TIMESTAMPTZ, status TEXT
);
CREATE TABLE IF NOT EXISTS data.events (
    event_id TEXT PRIMARY KEY, event_type TEXT, event_time TIMESTAMPTZ, customer_id TEXT,
    schema_version INTEGER
);
"""


def _dataset_specs(data):
    order_amounts = [row["amount_cents"] for row in data["orders"]]
    mean = sum(order_amounts) / len(order_amounts)
    std = (sum((value - mean) ** 2 for value in order_amounts) / (len(order_amounts) - 1)) ** 0.5
    return [
        {
            "name": "customers", "table_name": "customers", "primary_key": "customer_id",
            "description": "Synthetic customer master data", "owner": "data-platform",
            "freshness_column": "updated_at", "freshness_seconds": 86400,
            "expected_columns": ["customer_id", "name", "email", "region", "segment", "updated_at"],
        },
        {
            "name": "products", "table_name": "products", "primary_key": "product_id",
            "description": "Synthetic product catalog", "owner": "merchandising",
            "freshness_column": "updated_at", "freshness_seconds": 86400,
            "expected_columns": ["product_id", "name", "category", "unit_price_cents", "active", "updated_at"],
        },
        {
            "name": "orders", "table_name": "orders", "primary_key": "order_id",
            "description": "Synthetic order facts", "owner": "commerce",
            "freshness_column": "updated_at", "freshness_seconds": 86400,
            "expected_columns": ["order_id", "customer_id", "order_date", "updated_at", "amount_cents",
                                 "status", "invoice_number", "coupon_code"],
        },
        {
            "name": "payments", "table_name": "payments", "primary_key": "payment_id",
            "description": "Synthetic payment records", "owner": "finance",
            "freshness_column": "payment_date", "freshness_seconds": 86400,
            "expected_columns": ["payment_id", "order_id", "amount_cents", "currency", "payment_date", "status"],
        },
        {
            "name": "events", "table_name": "events", "primary_key": "event_id",
            "description": "Synthetic streaming event sample", "owner": "streaming",
            "freshness_column": "event_time", "freshness_seconds": 86400,
            "expected_columns": ["event_id", "event_type", "event_time", "customer_id", "schema_version"],
        },
    ]


def demo_rules(data):
    order_amounts = [row["amount_cents"] for row in data["orders"]]
    mean = sum(order_amounts) / len(order_amounts)
    std = (sum((value - mean) ** 2 for value in order_amounts) / (len(order_amounts) - 1)) ** 0.5
    return {
        "customers": [
            ("customer_not_null", "not_null", "customer_id", {}, "critical"),
            ("customer_unique", "unique", "customer_id", {}, "critical"),
            ("customer_email_format", "regex", "email", {"pattern": "^[^@\\s]+@[^@\\s]+\\.[a-z]+$"}, "critical"),
            ("customer_region_values", "accepted_values", "region", {"values": ["North", "South", "East", "West"]}, "warning"),
            ("customer_name_null_percent", "null_percent", "name", {"max_null_percent": 0}, "critical"),
            ("customer_schema", "schema_columns",
             None, {"columns": ["customer_id", "name", "email", "region", "segment", "updated_at"]}, "critical"),
            ("customer_freshness", "freshness", "updated_at", {"max_age_seconds": 86400}, "critical"),
            ("customer_volume", "row_count", None, {"min_value": 1, "max_value": 1000000}, "critical"),
        ],
        "products": [
            ("product_not_null", "not_null", "product_id", {}, "critical"),
            ("product_unique", "unique", "product_id", {}, "critical"),
            ("product_price_range", "range", "unit_price_cents", {"min_value": 1, "max_value": 1000000}, "critical"),
            ("product_category_values", "accepted_values", "category",
             {"values": ["Audio", "Home", "Outdoor", "Office"]}, "critical"),
            ("product_schema", "schema_columns",
             None, {"columns": ["product_id", "name", "category", "unit_price_cents", "active", "updated_at"]}, "critical"),
            ("product_volume", "row_count", None, {"min_value": 1, "max_value": 1000000}, "warning"),
        ],
        "orders": [
            ("order_not_null", "not_null", "order_id", {}, "critical"),
            ("order_unique", "unique", "order_id", {}, "critical"),
            ("order_customer_not_null", "not_null", "customer_id", {}, "critical"),
            ("order_amount_range", "range", "amount_cents", {"min_value": 1, "max_value": 100000000}, "critical"),
            ("order_status_values", "accepted_values", "status",
             {"values": ["paid", "pending", "shipped", "cancelled"]}, "critical"),
            ("order_invoice_unique", "unique", "invoice_number", {}, "critical"),
            ("order_invoice_format", "regex", "invoice_number", {"pattern": "^INV-[0-9]{4}$"}, "critical"),
            ("order_customer_referential", "referential", "customer_id",
             {"ref_table": "customers", "ref_column": "customer_id"}, "critical"),
            ("order_coupon_null_percent", "null_percent", "coupon_code", {"max_null_percent": 20}, "warning"),
            ("order_amount_distribution", "distribution", "amount_cents",
             {"baseline_mean": round(mean, 2), "baseline_std": round(std, 2), "z_threshold": 4, "min_samples": 30}, "warning"),
            ("order_schema", "schema_columns",
             None, {"columns": ["order_id", "customer_id", "order_date", "updated_at", "amount_cents",
                                "status", "invoice_number", "coupon_code"]}, "critical"),
            ("order_freshness", "freshness", "updated_at", {"max_age_seconds": 86400}, "critical"),
            ("order_volume", "row_count", None, {"min_value": 1, "max_value": 10000000}, "critical"),
        ],
        "payments": [
            ("payment_not_null", "not_null", "payment_id", {}, "critical"),
            ("payment_unique", "unique", "payment_id", {}, "critical"),
            ("payment_amount_range", "range", "amount_cents", {"min_value": 1, "max_value": 100000000}, "critical"),
            ("payment_status_values", "accepted_values", "status",
             {"values": ["captured", "pending", "failed"]}, "critical"),
            ("payment_order_referential", "referential", "order_id",
             {"ref_table": "orders", "ref_column": "order_id"}, "critical"),
            ("payment_currency_null_percent", "null_percent", "currency", {"max_null_percent": 0}, "warning"),
            ("payment_reconciliation", "reconciliation", "amount_cents",
             {"right_table": "orders", "right_column": "amount_cents", "method": "sum", "tolerance": 0}, "critical"),
            ("payment_schema", "schema_columns",
             None, {"columns": ["payment_id", "order_id", "amount_cents", "currency", "payment_date", "status"]}, "critical"),
            ("payment_freshness", "freshness", "payment_date", {"max_age_seconds": 86400}, "critical"),
            ("payment_volume", "row_count", None, {"min_value": 1, "max_value": 10000000}, "critical"),
        ],
        "events": [
            ("event_not_null", "not_null", "event_id", {}, "critical"),
            ("event_unique", "unique", "event_id", {}, "critical"),
            ("event_type_values", "accepted_values", "event_type",
             {"values": ["page_view", "product_view", "cart_add", "order_created", "payment_captured"]}, "critical"),
            ("event_customer_referential", "referential", "customer_id",
             {"ref_table": "customers", "ref_column": "customer_id"}, "critical"),
            ("event_customer_null_percent", "null_percent", "customer_id", {"max_null_percent": 5}, "warning"),
            ("event_schema", "schema_columns",
             None, {"columns": ["event_id", "event_type", "event_time", "customer_id", "schema_version"]}, "critical"),
            ("event_freshness", "freshness", "event_time", {"max_age_seconds": 86400}, "critical"),
            ("event_volume", "row_count", None, {"min_value": 1, "max_value": 1000000}, "critical"),
        ],
    }


def seed_demo():
    conn = connect()
    try:
        with conn.cursor() as cur:
            cur.execute(DATA_DDL)
            data = generate_demo()
            counts = {}
            for table, rows in data.items():
                cur.execute(f"SELECT COUNT(*) AS count FROM data.{table}")
                counts[table] = cur.fetchone()["count"]
                if counts[table] == 0 and rows:
                    columns = list(rows[0].keys())
                    col_sql = ", ".join(columns)
                    placeholders = ", ".join(["%s"] * len(columns))
                    cur.executemany(
                        f"INSERT INTO data.{table} ({col_sql}) VALUES ({placeholders})",
                        [[row[c] for c in columns] for row in rows],
                    )
            rules_by_dataset = demo_rules(data)
            for spec in _dataset_specs(data):
                cur.execute("SELECT id FROM datasets WHERE name=%s", (spec["name"],))
                existing = cur.fetchone()
                if existing:
                    dataset_id = existing["id"]
                else:
                    cur.execute(
                        """INSERT INTO datasets (name, table_name, primary_key, description, owner,
                               freshness_column, freshness_seconds, expected_columns)
                           VALUES (%s,%s,%s,%s,%s,%s,%s,%s) RETURNING id""",
                        (spec["name"], spec["table_name"], spec["primary_key"], spec["description"],
                         spec["owner"], spec["freshness_column"], spec["freshness_seconds"],
                         _json(spec["expected_columns"])),
                    )
                    dataset_id = cur.fetchone()["id"]
                for name, rule_type, column, config, severity in rules_by_dataset[spec["name"]]:
                    cur.execute(
                        "SELECT id FROM rules WHERE dataset_id=%s AND name=%s", (dataset_id, name)
                    )
                    if not cur.fetchone():
                        cur.execute(
                            """INSERT INTO rules (dataset_id, name, rule_type, column_name, config, severity, version)
                               VALUES (%s,%s,%s,%s,%s,%s,1)""",
                            (dataset_id, name, rule_type, column, _json(config), severity),
                        )
                pipeline_name = f"{spec['name']}_pipeline"
                cur.execute("SELECT id FROM pipelines WHERE name=%s", (pipeline_name,))
                if not cur.fetchone():
                    cur.execute(
                        "INSERT INTO pipelines (name, dataset_id, schedule_seconds, freshness_seconds) VALUES (%s,%s,86400,%s)",
                        (pipeline_name, dataset_id, spec["freshness_seconds"]),
                    )
        conn.commit()
    finally:
        conn.close()


def _json(value):
    from psycopg2.extras import Json
    return Json(value)
