from datetime import datetime, timezone

from retail import generator

NOW = datetime(2026, 1, 15, 12, tzinfo=timezone.utc)


def test_initial_batch_creates_master_data():
    data = generator.generate_batch(1, NOW, initial=True)
    assert len(data["customers"]) == generator.CUSTOMER_COUNT
    assert len(data["products"]) == generator.PRODUCT_COUNT


def test_later_batch_has_updates_and_deletes():
    data = generator.generate_batch(2, NOW, initial=False)
    assert {c["op"] for c in data["customers"]} == {"UPDATE", "DELETE"}
    assert data["products"] == []


def test_same_batch_is_reproducible():
    assert generator.generate_batch(7, NOW, False) == generator.generate_batch(7, NOW, False)


def test_retry_of_first_batch_is_still_initial(tmp_path):
    assert generator.is_initial_load(str(tmp_path), 1)
    generator.write_batch(str(tmp_path), 1, generator.generate_batch(1, NOW, True))
    assert generator.is_initial_load(str(tmp_path), 1)
    assert not generator.is_initial_load(str(tmp_path), 2)
