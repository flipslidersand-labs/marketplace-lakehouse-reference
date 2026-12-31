"""
Bronze layer tests.

Bronze contract: keep every input row (including bad values), add _ingested_at /
_source_file, store numeric columns as string, and write a readable Delta table.
"""

import os
import re
import sys

from pyspark.sql.types import StringType

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from marketplace_lakehouse.bronze import (
    ingest_inventory,
    ingest_orders,
    ingest_price_events,
)

ISO8601_Z = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d+)?Z$")


def _write(path, lines):
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")
    return str(path)


def _orders_file(tmp_path):
    return _write(
        tmp_path / "orders.jsonl",
        [
            '{"order_id":"O1","product_id":"P1","channel":"web","quantity":"2",'
            '"unit_price":"1200","ordered_at":"2026-07-12T01:23:00Z","extra_field":"x"}',
            # invalid numeric values and no extra_field
            '{"order_id":"O2","product_id":"P1","channel":"app","quantity":"abc",'
            '"unit_price":"-5","ordered_at":"not-a-date"}',
            # JSON numbers (not strings)
            '{"order_id":"O3","product_id":"P2","channel":"web","quantity":3,"unit_price":99.5,'
            '"ordered_at":"2026-07-12T02:00:00Z"}',
            # broken JSON line
            '{"order_id":"O4","product_id":',
        ],
    )


def _assert_metadata(rows, source):
    for r in rows:
        assert ISO8601_Z.match(r["_ingested_at"]), r["_ingested_at"]
        assert r["_source_file"] == source


def test_ingest_orders_keeps_all_rows_and_bad_values(spark, tmp_path):
    src = _orders_file(tmp_path)
    out = str(tmp_path / "bronze_orders")
    ingest_orders(spark, src, out)

    df = spark.read.format("delta").load(out)
    assert df.count() == 4  # broken JSON line is kept, not dropped
    by_id = {r["order_id"]: r for r in df.collect() if r["order_id"]}
    assert by_id["O2"]["quantity"] == "abc"
    assert by_id["O2"]["unit_price"] == "-5"
    assert by_id["O2"]["ordered_at"] == "not-a-date"


def test_ingest_orders_extra_field_present_or_absent(spark, tmp_path):
    out = str(tmp_path / "bronze_orders")
    ingest_orders(spark, _orders_file(tmp_path), out)

    by_id = {r["order_id"]: r for r in spark.read.format("delta").load(out).collect()}
    assert by_id["O1"]["extra_field"] == "x"
    assert by_id["O2"]["extra_field"] is None


def test_ingest_orders_numeric_columns_are_string(spark, tmp_path):
    out = str(tmp_path / "bronze_orders")
    ingest_orders(spark, _orders_file(tmp_path), out)

    df = spark.read.format("delta").load(out)
    for col in ("quantity", "unit_price"):
        assert isinstance(df.schema[col].dataType, StringType)
    by_id = {r["order_id"]: r for r in df.collect()}
    assert by_id["O3"]["quantity"] == "3"
    assert by_id["O3"]["unit_price"] == "99.5"


def test_ingest_orders_broken_json_line_is_null_row_with_metadata(spark, tmp_path):
    src = _orders_file(tmp_path)
    out = str(tmp_path / "bronze_orders")
    ingest_orders(spark, src, out)

    rows = spark.read.format("delta").load(out).collect()
    broken = [r for r in rows if r["order_id"] is None]
    assert len(broken) == 1
    assert broken[0]["quantity"] is None
    _assert_metadata(rows, src)


def test_ingest_orders_broken_json_line_keeps_raw_text(spark, tmp_path):
    out = str(tmp_path / "bronze_orders")
    ingest_orders(spark, _orders_file(tmp_path), out)

    rows = spark.read.format("delta").load(out).collect()
    broken = [r for r in rows if r["order_id"] is None]
    assert [r["_corrupt_record"] for r in broken] == ['{"order_id":"O4","product_id":']
    assert all(r["_corrupt_record"] is None for r in rows if r["order_id"])


def test_ingest_price_events_broken_json_line_keeps_raw_text(spark, tmp_path):
    src = _write(
        tmp_path / "price_events.jsonl",
        [
            '{"product_id":"P1","old_price":"1","new_price":"2"}',
            '{"product_id":"P3","old_price":',
        ],
    )
    out = str(tmp_path / "bronze_price_events")
    ingest_price_events(spark, src, out)

    rows = spark.read.format("delta").load(out).collect()
    raw = [r["_corrupt_record"] for r in rows if r["_corrupt_record"]]
    assert raw == ['{"product_id":"P3","old_price":']


def test_ingest_orders_returns_dataframe_with_metadata(spark, tmp_path):
    src = _orders_file(tmp_path)
    out = str(tmp_path / "bronze_orders")
    df = ingest_orders(spark, src, out)

    assert {"_ingested_at", "_source_file"} <= set(df.columns)
    assert df.count() == 4


def test_ingest_inventory_keeps_bad_values_and_missing_columns(spark, tmp_path):
    src = _write(
        tmp_path / "inventory.csv",
        [
            "product_id,warehouse,quantity,updated_at",
            "P1,W1,10,2026-07-12T00:00:00Z",
            "P2,W1,abc,not-a-date",
            "P3,W2",  # missing trailing columns
        ],
    )
    out = str(tmp_path / "bronze_inventory")
    ingest_inventory(spark, src, out)

    df = spark.read.format("delta").load(out)
    assert df.count() == 3
    assert isinstance(df.schema["quantity"].dataType, StringType)
    by_id = {r["product_id"]: r for r in df.collect()}
    assert by_id["P2"]["quantity"] == "abc"
    assert by_id["P3"]["quantity"] is None
    assert by_id["P3"]["updated_at"] is None
    _assert_metadata(df.collect(), src)


def test_ingest_inventory_header_without_column_yields_null(spark, tmp_path):
    src = _write(
        tmp_path / "inventory.csv",
        ["product_id,warehouse,quantity", "P1,W1,10"],  # updated_at column absent
    )
    out = str(tmp_path / "bronze_inventory")
    ingest_inventory(spark, src, out)

    rows = spark.read.format("delta").load(out).collect()
    assert len(rows) == 1
    assert rows[0]["quantity"] == "10"
    assert rows[0]["updated_at"] is None


def test_ingest_price_events_keeps_all_rows(spark, tmp_path):
    src = _write(
        tmp_path / "price_events.jsonl",
        [
            '{"product_id":"P1","old_price":"100","new_price":"120",'
            '"changed_at":"2026-07-12T00:00:00Z","source":"erp"}',
            '{"product_id":"P2","old_price":"x","new_price":"-1","changed_at":"bad"}',
            '{"product_id":"P3","old_price":',  # broken JSON line
        ],
    )
    out = str(tmp_path / "bronze_price_events")
    ingest_price_events(spark, src, out)

    df = spark.read.format("delta").load(out)
    assert df.count() == 3
    for col in ("old_price", "new_price"):
        assert isinstance(df.schema[col].dataType, StringType)
    by_id = {r["product_id"]: r for r in df.collect() if r["product_id"]}
    assert by_id["P2"]["old_price"] == "x"
    assert by_id["P2"]["new_price"] == "-1"
    assert by_id["P2"]["source"] is None
    _assert_metadata(df.collect(), src)
