"""Generate realistic structured CSV files and semi-structured JSON API payloads.

Deliberately injects real-world data quality defects so the Silver quarantine,
window-function deduplication, automated data profiling, anomaly detection,
and SQL reconciliation checks can be demonstrated end to end:
  - Duplicate order_ids with newer updated_at timestamps (tests deduplication)
  - Null order_id / null customer_id / negative amount / invalid currency (tests quarantine)
  - Multi-day revenue anomaly spike on Day 28 (tests rolling 7-day z-score anomaly detection)
  - Nested JSON payment webhook events (tests semi-structured struct/array flattening)
  - Live FX rates fetched from Frankfurter REST API with automatic offline fallback
"""

from __future__ import annotations

import csv
import json
import random
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
import yaml


def load_config(config_path: str | Path = "config/pipeline_config.yaml") -> dict[str, Any]:
    with open(config_path, "r", encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def fetch_fx_rates(config: dict[str, Any], allow_network: bool = True) -> dict[str, Any]:
    """Fetch semi-structured FX rates JSON from REST API, falling back cleanly if offline."""
    api_url = config["sources"]["fx_api_url"]
    fallback_rates = config["sources"]["fallback_fx_rates"]

    if allow_network:
        try:
            resp = requests.get(api_url, timeout=5)
            resp.raise_for_status()
            payload = resp.json()
            rates = {"USD": 1.0, **payload.get("rates", {})}
            filtered = {k: float(rates.get(k, v)) for k, v in fallback_rates.items()}
            return {
                "source": api_url,
                "base": "USD",
                "as_of_date": payload.get("date", date.today().isoformat()),
                "fetched_at": datetime.now(timezone.utc).isoformat(),
                "is_live_api": True,
                "rates": filtered,
            }
        except Exception:
            pass

    return {
        "source": "fallback_fx_snapshot",
        "base": "USD",
        "as_of_date": date.today().isoformat(),
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "is_live_api": False,
        "rates": fallback_rates,
    }


def generate_datasets(
    output_dir: str | Path = "data/raw",
    config_path: str | Path = "config/pipeline_config.yaml",
    num_days: int = 30,
    orders_per_day: int = 40,
    seed: int = 42,
    allow_network: bool = True,
) -> dict[str, Any]:
    """Create raw structured CSVs and semi-structured JSON payloads in `output_dir`."""
    rng = random.Random(seed)
    config = load_config(config_path)
    out = Path(output_dir)
    out.mkdir(parents=True, exist_ok=True)

    # 1. Structured Customers CSV
    countries = ["US", "DE", "GB", "IN", "CA", "AU"]
    segments = ["Consumer", "SMB", "Enterprise"]
    customers: list[dict[str, Any]] = []
    base_signup = date(2025, 1, 1)

    for i in range(1, 151):
        cid = f"CUST-{i:04d}"
        country = rng.choice(countries)
        email = None if i % 25 == 0 else f"customer{i}@example.com"  # ~4% missing emails
        customers.append(
            {
                "customer_id": cid,
                "customer_name": f"Customer {i:04d}",
                "email": email or "",
                "country": country,
                "segment": rng.choice(segments),
                "signup_date": (base_signup + timedelta(days=rng.randint(0, 365))).isoformat(),
                "updated_at": datetime(2026, 10, 1, 8, 0, tzinfo=timezone.utc).isoformat(),
            }
        )

    # Inject 3 duplicate customer records with newer updated_at (for window dedup)
    for dup_idx in [1, 10, 20]:
        dup = dict(customers[dup_idx])
        dup["segment"] = "Enterprise"
        dup["updated_at"] = datetime(2026, 10, 15, 12, 30, tzinfo=timezone.utc).isoformat()
        customers.append(dup)

    _write_csv(
        out / "customers.csv",
        customers,
        ["customer_id", "customer_name", "email", "country", "segment", "signup_date", "updated_at"],
    )

    # 2. Structured Products CSV
    categories = [
        ("Electronics", 120.0, 650.0),
        ("Home & Kitchen", 25.0, 180.0),
        ("Apparel", 18.0, 120.0),
        ("Sports", 30.0, 240.0),
        ("Books", 12.0, 55.0),
    ]
    products: list[dict[str, Any]] = []
    for i in range(1, 41):
        cat, low, high = categories[(i - 1) % len(categories)]
        products.append(
            {
                "product_id": f"PROD-{i:03d}",
                "product_name": f"{cat} Item {i:03d}",
                "category": cat,
                "unit_price_usd": round(rng.uniform(low, high), 2),
                "is_active": "true",
            }
        )

    _write_csv(
        out / "products.csv",
        products,
        ["product_id", "product_name", "category", "unit_price_usd", "is_active"],
    )

    # 3. Fetch FX rates (API + fallback)
    fx_payload = fetch_fx_rates(config, allow_network=allow_network)
    (out / "fx_rates.json").write_text(json.dumps(fx_payload, indent=2), encoding="utf-8")
    fx_rates: dict[str, float] = fx_payload["rates"]

    # 4. Structured Orders CSV + Semi-structured Nested Payment Events JSONL
    country_currency = {
        "US": "USD",
        "DE": "EUR",
        "GB": "GBP",
        "IN": "INR",
        "CA": "CAD",
        "AU": "AUD",
    }
    statuses = ["COMPLETED", "COMPLETED", "COMPLETED", "SHIPPED", "PROCESSING", "CANCELLED"]
    card_brands = ["VISA", "MASTERCARD", "AMEX"]
    providers = ["stripe", "adyen", "braintree"]

    start_date = date(2026, 11, 1)
    orders: list[dict[str, Any]] = []
    payment_events: list[dict[str, Any]] = []
    order_seq = 1

    for day_offset in range(num_days):
        order_day = start_date + timedelta(days=day_offset)
        # Inject an obvious revenue anomaly on day index 27 (Nov 28) for US/EU orders
        is_anomaly_day = day_offset == num_days - 3
        daily_count = orders_per_day + (25 if is_anomaly_day else rng.randint(-4, 4))

        for _ in range(daily_count):
            oid = f"ORD-{order_seq:06d}"
            order_seq += 1
            cust = rng.choice(customers[:150])
            prod = rng.choice(products)
            currency = country_currency[cust["country"]]
            qty = rng.randint(1, 3) * (4 if is_anomaly_day else 1)
            usd_amount = prod["unit_price_usd"] * qty
            local_amount = round(usd_amount * fx_rates[currency], 2)
            created_ts = datetime(
                order_day.year,
                order_day.month,
                order_day.day,
                rng.randint(0, 23),
                rng.randint(0, 59),
                rng.randint(0, 59),
                tzinfo=timezone.utc,
            )

            status = rng.choice(statuses)
            orders.append(
                {
                    "order_id": oid,
                    "customer_id": cust["customer_id"],
                    "product_id": prod["product_id"],
                    "order_date": order_day.isoformat(),
                    "quantity": qty,
                    "amount_local": local_amount,
                    "currency": currency,
                    "order_status": status,
                    "updated_at": created_ts.isoformat(),
                }
            )

            # Nested semi-structured payment event
            payment_events.append(
                {
                    "event_id": f"EVT-{order_seq:06d}",
                    "order_id": oid,
                    "event_timestamp": (created_ts + timedelta(seconds=rng.randint(5, 120))).isoformat(),
                    "payment": {
                        "method": rng.choice(["CARD", "WALLET", "BANK_TRANSFER"]),
                        "provider": rng.choice(providers),
                        "settled": status != "CANCELLED",
                        "card": {
                            "brand": rng.choice(card_brands),
                            "last4": f"{rng.randint(1000, 9999)}",
                        },
                    },
                    "risk": {
                        "score": round(rng.uniform(0.01, 0.95), 3),
                        "flags": ["high_value"] if usd_amount > 1500 else [],
                    },
                }
            )

    # Inject duplicate orders (late-arriving status updates that MUST win deduplication)
    for sample_idx in range(0, 20):
        orig = dict(orders[sample_idx * 5])
        orig["order_status"] = "COMPLETED"
        orig_ts = datetime.fromisoformat(orig["updated_at"])
        orig["updated_at"] = (orig_ts + timedelta(hours=6)).isoformat()
        orders.append(orig)

    # Inject dirty / corrupt records (MUST be routed to silver_quarantine)
    dirty_rows = [
        # Missing order_id
        {
            "order_id": "",
            "customer_id": "CUST-0001",
            "product_id": "PROD-001",
            "order_date": start_date.isoformat(),
            "quantity": 1,
            "amount_local": 99.99,
            "currency": "USD",
            "order_status": "COMPLETED",
            "updated_at": datetime(2026, 11, 2, 10, 0, tzinfo=timezone.utc).isoformat(),
        },
        # Missing customer_id
        {
            "order_id": "ORD-BAD-001",
            "customer_id": "",
            "product_id": "PROD-002",
            "order_date": start_date.isoformat(),
            "quantity": 2,
            "amount_local": 150.0,
            "currency": "USD",
            "order_status": "COMPLETED",
            "updated_at": datetime(2026, 11, 3, 10, 0, tzinfo=timezone.utc).isoformat(),
        },
        # Negative amount
        {
            "order_id": "ORD-BAD-002",
            "customer_id": "CUST-0005",
            "product_id": "PROD-003",
            "order_date": start_date.isoformat(),
            "quantity": 1,
            "amount_local": -45.50,
            "currency": "EUR",
            "order_status": "COMPLETED",
            "updated_at": datetime(2026, 11, 4, 10, 0, tzinfo=timezone.utc).isoformat(),
        },
        # Zero quantity
        {
            "order_id": "ORD-BAD-003",
            "customer_id": "CUST-0006",
            "product_id": "PROD-004",
            "order_date": start_date.isoformat(),
            "quantity": 0,
            "amount_local": 50.0,
            "currency": "GBP",
            "order_status": "SHIPPED",
            "updated_at": datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc).isoformat(),
        },
        # Unsupported currency
        {
            "order_id": "ORD-BAD-004",
            "customer_id": "CUST-0007",
            "product_id": "PROD-005",
            "order_date": start_date.isoformat(),
            "quantity": 1,
            "amount_local": 200.0,
            "currency": "XYZ",
            "order_status": "COMPLETED",
            "updated_at": datetime(2026, 11, 6, 10, 0, tzinfo=timezone.utc).isoformat(),
        },
        # Invalid order status
        {
            "order_id": "ORD-BAD-005",
            "customer_id": "CUST-0008",
            "product_id": "PROD-006",
            "order_date": start_date.isoformat(),
            "quantity": 1,
            "amount_local": 120.0,
            "currency": "USD",
            "order_status": "UNKNOWN_STATE",
            "updated_at": datetime(2026, 11, 7, 10, 0, tzinfo=timezone.utc).isoformat(),
        },
    ]
    orders.extend(dirty_rows)

    _write_csv(
        out / "orders.csv",
        orders,
        [
            "order_id",
            "customer_id",
            "product_id",
            "order_date",
            "quantity",
            "amount_local",
            "currency",
            "order_status",
            "updated_at",
        ],
    )

    with open(out / "payment_events.jsonl", "w", encoding="utf-8") as fh:
        for ev in payment_events:
            fh.write(json.dumps(ev) + "\n")

    return {
        "output_dir": str(out.resolve()),
        "customers_rows": len(customers),
        "products_rows": len(products),
        "orders_rows": len(orders),
        "payment_events_rows": len(payment_events),
        "fx_live_api": fx_payload["is_live_api"],
        "injected_dirty_orders": len(dirty_rows),
        "injected_duplicate_orders": 20,
    }


def _write_csv(path: Path, rows: list[dict[str, Any]], fieldnames: list[str]) -> None:
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    summary = generate_datasets()
    print(json.dumps(summary, indent=2))

