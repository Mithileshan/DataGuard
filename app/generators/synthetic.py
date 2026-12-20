"""Seeded synthetic datasets for DataGuard demo and benchmark workloads."""
from datetime import datetime, timedelta, timezone
import random


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def generate_demo(seed=42):
    rng = random.Random(seed)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    customers = []
    for i in range(1, 41):
        customers.append({
            "customer_id": f"c{i:03d}", "name": f"Customer {i:03d}",
            "email": f"c{i:03d}@example.test", "region": ["North", "South", "East", "West"][(i - 1) % 4],
            "segment": ["SMB", "Mid", "Enterprise"][(i - 1) % 3], "updated_at": iso(now - timedelta(minutes=30)),
        })
    products = []
    for i in range(1, 31):
        products.append({
            "product_id": f"p{i:03d}", "name": f"Product {i:03d}",
            "category": ["Audio", "Home", "Outdoor", "Office"][(i - 1) % 4],
            "unit_price_cents": 500 + (i - 1) * 100, "active": i % 5 != 0,
            "updated_at": iso(now - timedelta(minutes=45)),
        })
    orders = []
    for i in range(1, 81):
        amount = rng.randint(1000, 9000)
        order_time = now - timedelta(hours=rng.randint(0, 10))
        orders.append({
            "order_id": f"o{i:04d}", "customer_id": f"c{(i - 1) % 40 + 1:03d}",
            "order_date": iso(order_time), "updated_at": iso(now - timedelta(minutes=20)),
            "amount_cents": amount,
            "status": ["paid", "pending", "shipped", "cancelled"][i % 4],
            "invoice_number": f"INV-{i:04d}",
            "coupon_code": None if i % 10 == 0 else f"SAVE{i % 5}",
        })
    payments = []
    for i, order in enumerate(orders, start=1):
        payments.append({
            "payment_id": f"pay{i:04d}", "order_id": order["order_id"],
            "amount_cents": order["amount_cents"], "currency": "USD",
            "payment_date": order["order_date"],
            "status": ["captured", "captured", "pending", "failed"][i % 4],
        })
    events = []
    for i in range(1, 101):
        events.append({
            "event_id": f"e{i:05d}",
            "event_type": ["page_view", "product_view", "cart_add", "order_created", "payment_captured"][i % 5],
            "event_time": iso(now - timedelta(minutes=rng.randint(1, 120))),
            "customer_id": f"c{(i - 1) % 40 + 1:03d}",
            "schema_version": 1,
        })
    return {"customers": customers, "products": products, "orders": orders,
            "payments": payments, "events": events}


def generate_benchmark(records, seed=42):
    """Generate records with labelled injected failures for precision/recall/F1."""
    rng = random.Random(seed)
    now = datetime.now(timezone.utc).replace(microsecond=0)
    rows = []
    labels = {
        "label_missing_customer": set(),
        "label_invalid_amount": set(),
        "label_duplicate_invoice": set(),
        "label_invalid_category": set(),
        "label_bad_invoice_format": set(),
    }
    last_invoice = None
    for i in range(1, records + 1):
        record_id = f"r{i:07d}"
        invoice = f"INV-{i:07d}"
        row = {
            "record_id": record_id,
            "invoice_no": invoice,
            "customer_id": f"c{i % 500 + 1:04d}",
            "amount_cents": rng.randint(100, 900),
            "category": ["A", "B", "C"][i % 3],
            "event_time": iso(now - timedelta(minutes=5)),
        }
        slot = i % 100
        if slot == 1:
            row["customer_id"] = None
            labels["label_missing_customer"].add(record_id)
        elif slot == 2:
            row["amount_cents"] = -rng.randint(1, 50)
            labels["label_invalid_amount"].add(record_id)
        elif slot == 3:
            row["invoice_no"] = f"BAD-{i:07d}"
            labels["label_bad_invoice_format"].add(record_id)
        elif slot == 4:
            row["category"] = "INVALID"
            labels["label_invalid_category"].add(record_id)
        elif slot == 5 and last_invoice is not None:
            row["invoice_no"] = last_invoice
            labels["label_duplicate_invoice"].add(record_id)
            # The original record sharing the duplicated invoice is also a violation.
            labels["label_duplicate_invoice"].add(f"r{i - 1:07d}")
        if slot != 5:
            last_invoice = row["invoice_no"]
        rows.append(row)
    return rows, {key: sorted(value) for key, value in labels.items()}


def generate_acceptance_records(seed=7):
    now = datetime.now(timezone.utc).replace(microsecond=0)
    rng = random.Random(seed)
    rows = []
    for i in range(1, 16):
        rows.append({
            "record_id": f"a{i:03d}", "customer_id": f"c{(i % 40) + 1:03d}",
            "amount_cents": rng.randint(100, 500), "category": ["A", "B"][i % 2],
            "event_time": iso(now - timedelta(minutes=i)), "invoice_no": f"AC-{i:04d}",
            "ref_code": f"REF-{i:04d}", "schema_version": 1,
        })
    # Labelled corruptions
    rows.append({"record_id": "bad_missing", "customer_id": None, "amount_cents": 200,
                 "category": "A", "event_time": iso(now - timedelta(minutes=20)),
                 "invoice_no": "AC-1001", "ref_code": "REF-1001", "schema_version": 1})
    rows.append({"record_id": "bad_range", "customer_id": "c001", "amount_cents": -50,
                 "category": "B", "event_time": iso(now - timedelta(minutes=21)),
                 "invoice_no": "AC-1002", "ref_code": "REF-1002", "schema_version": 1})
    rows.append({"record_id": "bad_format", "customer_id": "c002", "amount_cents": 300,
                 "category": "A", "event_time": iso(now - timedelta(minutes=22)),
                 "invoice_no": "AC-1003", "ref_code": "NOT-A-REF", "schema_version": 1})
    rows.append({"record_id": "bad_duplicate", "customer_id": "c003", "amount_cents": 400,
                 "category": "B", "event_time": iso(now - timedelta(minutes=23)),
                 "invoice_no": "AC-0001", "ref_code": "REF-1004", "schema_version": 1})
    rows.append({"record_id": "bad_fk", "customer_id": "c_missing", "amount_cents": 500,
                 "category": "A", "event_time": iso(now - timedelta(minutes=24)),
                 "invoice_no": "AC-1005", "ref_code": "REF-1005", "schema_version": 1})
    rows.append({"record_id": "warn_category", "customer_id": "c004", "amount_cents": 600,
                 "category": "BAD_CATEGORY", "event_time": iso(now - timedelta(minutes=25)),
                 "invoice_no": "AC-1006", "ref_code": "REF-1006", "schema_version": 1})
    return rows
