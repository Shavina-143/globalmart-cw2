import random
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "phase2_streaming"))
from producer import EVENT_TYPES, build_event  # noqa: E402

START = datetime(2026, 12, 31, tzinfo=timezone.utc)
FIELDS = {"event_id", "product_id", "category", "event_type", "metric_value", "latency_ms", "event_timestamp"}


def make(sat, n=0, seed=1):
    row = {"product_id": "5874", "category": "Laptops", "secondary_metric": sat}
    return build_event(row, n, START, random.Random(seed))


def test_exactly_seven_fields():
    assert set(make(4)) == FIELDS


def test_metric_value_formula():
    assert [make(s)["metric_value"] for s in (1, 3, 5)] == [-1.0, 0.0, 1.0]


def test_valid_values_and_order():
    first, later = make(4, 0), make(4, 50)
    assert first["event_type"] in EVENT_TYPES and first["latency_ms"] >= 0
    assert datetime.fromisoformat(later["event_timestamp"]) > datetime.fromisoformat(first["event_timestamp"])
    assert first["event_id"] != later["event_id"]


def test_same_seed_gives_same_event():
    assert make(4) == make(4)
