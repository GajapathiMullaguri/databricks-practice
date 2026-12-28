"""Synthetic source system. Plain Python, so it is easy to test.

The first batch creates all customers and products and 30 days of order history.
Later batches add new orders, customer changes and a few deletes.
Some bad and duplicate rows are injected on purpose.
"""

import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

CITIES = ["Bengaluru", "Chennai", "Hyderabad", "Mumbai", "Pune", "Delhi"]
SEGMENTS = ["consumer", "business", "premium"]
CATEGORIES = ["books", "electronics", "grocery", "home", "sports"]
CUSTOMER_COUNT = 200
PRODUCT_COUNT = 40
ENTITIES = ("orders", "customers", "products")


def _ts(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _customer(rng: random.Random, number: int, op: str, when: datetime, batch_id: int) -> dict:
    return {
        "customer_id": f"C{number:04d}",
        "name": f"Customer {number}",
        "email": f"customer{number}@example.com",
        "city": rng.choice(CITIES),
        "segment": rng.choice(SEGMENTS),
        "op": op,
        "updated_at": _ts(when),
        "batch_id": batch_id,
    }


def _price(product_number: int) -> float:
    return round(50 + (product_number * 37) % 950 + 0.99, 2)


def generate_batch(batch_id: int, now: datetime, initial: bool, orders: int = 500, bad_rate: float = 0.03) -> dict:
    """Return {"orders": [...], "customers": [...], "products": [...]} for one batch."""
    rng = random.Random(batch_id)
    history_start = datetime(2020, 1, 1, tzinfo=timezone.utc)
    customers, products = [], []

    if initial:
        customers = [_customer(rng, n, "INSERT", history_start, batch_id) for n in range(1, CUSTOMER_COUNT + 1)]
        products = [
            {
                "product_id": f"P{n:03d}",
                "product_name": f"Product {n}",
                "category": CATEGORIES[n % len(CATEGORIES)],
                "list_price": _price(n),
                "updated_at": _ts(history_start),
                "batch_id": batch_id,
            }
            for n in range(1, PRODUCT_COUNT + 1)
        ]
    else:
        changed = rng.sample(range(1, CUSTOMER_COUNT + 1), 12)
        customers = [_customer(rng, n, "UPDATE", now, batch_id) for n in changed[:10]]
        customers += [_customer(rng, n, "DELETE", now, batch_id) for n in changed[10:]]

    window = timedelta(days=30 if initial else 1)
    rows = []
    for i in range(orders):
        product = rng.randint(1, PRODUCT_COUNT)
        placed = now - window * rng.random()
        rows.append(
            {
                "order_id": f"O{batch_id}-{i:05d}",
                "customer_id": f"C{rng.randint(1, CUSTOMER_COUNT):04d}",
                "product_id": f"P{product:03d}",
                "quantity": rng.randint(1, 5),
                "unit_price": _price(product),
                "status": "PLACED",
                "order_ts": _ts(placed),
                "event_ts": _ts(placed),
                "batch_id": batch_id,
            }
        )

    bad = rng.sample(range(orders), int(orders * bad_rate))
    for position, i in enumerate(bad):
        field, value = [("customer_id", None), ("quantity", -1), ("unit_price", 0.0)][position % 3]
        rows[i][field] = value

    good = [r for i, r in enumerate(rows) if i not in set(bad)]
    changes = [
        {**r, "status": rng.choice(["SHIPPED", "DELIVERED", "CANCELLED"]), "event_ts": _ts(now)}
        for r in rng.sample(good, len(good) // 5)
    ]
    duplicates = rng.sample(good, len(good) // 50)
    return {"orders": rows + changes + duplicates, "customers": customers, "products": products}


def is_initial_load(landing: str, batch_id: int) -> bool:
    """True when no other batch has landed yet. A retry of the first batch is still initial."""
    files = Path(landing, "customers").glob("batch_*.json")
    return all(f.name == f"batch_{batch_id}.json" for f in files)


def write_batch(landing: str, batch_id: int, data: dict) -> dict:
    """Write one JSON-lines file per entity. Re-running a batch overwrites the same files."""
    counts = {}
    for entity in ENTITIES:
        rows = data[entity]
        counts[entity] = len(rows)
        if not rows:
            continue
        folder = Path(landing, entity)
        folder.mkdir(parents=True, exist_ok=True)
        (folder / f"batch_{batch_id}.json").write_text("".join(json.dumps(r) + "\n" for r in rows))
    return counts
