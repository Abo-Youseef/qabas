"""Local checks for missing source keys, duplicate business keys and time conversion."""
from datetime import datetime, timezone
import pyarrow as pa
import pytest
from qabas_local import lake, db


def test_duplicate_dimension_rejected_before_commit(tmp_path):
    data = pa.table({"category_id": pa.array([1, 1], type=pa.int32())})
    with pytest.raises(ValueError, match="Non-unique"):
        lake.merge(tmp_path, "gold/dim_category", data, "demo")


def test_midnight_boundary():
    assert lake.local_day(datetime(2025, 1, 1, 20, 59, tzinfo=timezone.utc)).day == 1
    assert lake.local_day(datetime(2025, 1, 1, 21, tzinfo=timezone.utc)).day == 2


def test_key_is_required(monkeypatch):
    monkeypatch.setenv("HMAC_KEY", "00")
    with pytest.raises(ValueError):
        db.token("demo", "student", 1)
