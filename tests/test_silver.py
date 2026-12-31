"""
Silver layer acceptance tests.

Focus: explicit business acceptance criteria, not line coverage.
Each test verifies one specific data quality rule.
"""

import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StringType,
    StructField,
    StructType,
)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from marketplace_lakehouse.silver import (
    validate_inventory,
    validate_orders,
    validate_price_events,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def make_order(spark: SparkSession, **overrides) -> object:
    defaults = {
        "order_id": "ORD-99999",
        "product_id": "SKU-001",
        "channel": "web",
        "quantity": "2",
        "unit_price": "1200",
        "ordered_at": "2026-07-12T01:23:00Z",
        "_ingested_at": "2026-07-12T09:00:00Z",
        "_source_file": "test",
        "extra_field": None,
    }
    defaults.update(overrides)
    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("channel", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("unit_price", StringType(), True),
            StructField("ordered_at", StringType(), True),
            StructField("_ingested_at", StringType(), True),
            StructField("_source_file", StringType(), True),
            StructField("extra_field", StringType(), True),
        ]
    )
    return spark.createDataFrame([defaults], schema=schema)


# ---------------------------------------------------------------------------
# Orders — quarantine tests
# ---------------------------------------------------------------------------


class TestOrdersQuarantine:
    def test_null_order_id_is_quarantined(self, spark):
        df = make_order(spark, order_id=None)
        clean, quarantine = validate_orders(df)
        assert clean.count() == 0
        assert quarantine.count() == 1
        reason = quarantine.select("_quarantine_reason").first()[0]
        assert reason == "MISSING_ORDER_ID"

    def test_null_product_id_is_quarantined(self, spark):
        df = make_order(spark, product_id=None)
        clean, quarantine = validate_orders(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "MISSING_PRODUCT_ID").count() == 1

    def test_zero_quantity_is_quarantined(self, spark):
        df = make_order(spark, quantity="0")
        clean, quarantine = validate_orders(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_QUANTITY").count() == 1

    def test_negative_quantity_is_quarantined(self, spark):
        df = make_order(spark, quantity="-3")
        clean, quarantine = validate_orders(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_QUANTITY").count() == 1

    def test_invalid_timestamp_is_quarantined(self, spark):
        df = make_order(spark, ordered_at="NOT-A-DATE")
        clean, quarantine = validate_orders(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_TIMESTAMP").count() == 1

    def test_valid_order_passes_through(self, spark):
        df = make_order(spark)
        clean, quarantine = validate_orders(df)
        assert clean.count() == 1
        assert quarantine.count() == 0

    def test_duplicate_order_ids_deduplicated(self, spark):
        schema = StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("product_id", StringType(), True),
                StructField("channel", StringType(), True),
                StructField("quantity", StringType(), True),
                StructField("unit_price", StringType(), True),
                StructField("ordered_at", StringType(), True),
                StructField("_ingested_at", StringType(), True),
                StructField("_source_file", StringType(), True),
                StructField("extra_field", StringType(), True),
            ]
        )
        rows = [
            ("ORD-001", "SKU-001", "web", "1", "1000", "2026-07-12T01:00:00Z", "t", "f", None),
            ("ORD-001", "SKU-001", "web", "2", "1000", "2026-07-12T02:00:00Z", "t", "f", None),
            ("ORD-002", "SKU-002", "mobile", "3", "2000", "2026-07-12T01:00:00Z", "t", "f", None),
        ]
        df = spark.createDataFrame(rows, schema=schema)
        clean, quarantine = validate_orders(df)
        # Only one ORD-001 should survive (latest: 02:00)
        assert clean.count() == 2
        dup_order = clean.filter(F.col("order_id") == "ORD-001").first()
        # Later record has quantity=2; time string comparison is timezone-dependent
        assert dup_order["quantity"] == 2
        # The earlier duplicate is quarantined
        assert quarantine.filter(F.col("_quarantine_reason") == "DUPLICATE_ORDER").count() == 1

    def test_same_ordered_at_survivor_independent_of_row_order(self, spark):
        schema = StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("product_id", StringType(), True),
                StructField("channel", StringType(), True),
                StructField("quantity", StringType(), True),
                StructField("unit_price", StringType(), True),
                StructField("ordered_at", StringType(), True),
                StructField("_ingested_at", StringType(), True),
                StructField("_source_file", StringType(), True),
            ]
        )
        a = ("ORD-1", "SKU-1", "web", "5", "900", "2026-07-12T01:00:00Z", "t", "f")
        b = ("ORD-1", "SKU-1", "web", "2", "1100", "2026-07-12T01:00:00Z", "t", "f")
        survivors = set()
        for rows in ([a, b], [b, a]):
            # one partition per row so physical order really differs
            df = spark.createDataFrame(rows, schema=schema).repartition(2)
            clean, quarantine = validate_orders(df)
            assert clean.count() == 1
            assert quarantine.filter(F.col("_quarantine_reason") == "DUPLICATE_ORDER").count() == 1
            survivors.add(clean.first()["quantity"])
        assert survivors == {2}


# ---------------------------------------------------------------------------
# Inventory
# ---------------------------------------------------------------------------


class TestInventoryValidation:
    def _make_inv(self, spark, **overrides):
        defaults = {
            "product_id": "SKU-001",
            "warehouse": "tokyo",
            "quantity": "100",
            "updated_at": "2026-07-12T01:00:00Z",
            "_ingested_at": "2026-07-12T09:00:00Z",
            "_source_file": "test",
        }
        defaults.update(overrides)
        schema = StructType([StructField(k, StringType(), True) for k in defaults])
        return spark.createDataFrame([defaults], schema=schema)

    def test_null_product_id_quarantined(self, spark):
        df = self._make_inv(spark, product_id=None)
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "MISSING_PRODUCT_ID").count() == 1

    def test_invalid_timestamp_quarantined(self, spark):
        df = self._make_inv(spark, updated_at="BAD")
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_TIMESTAMP").count() == 1

    def test_non_numeric_quantity_quarantined(self, spark):
        df = self._make_inv(spark, quantity="abc")
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_QUANTITY").count() == 1

    def test_empty_quantity_quarantined(self, spark):
        df = self._make_inv(spark, quantity="")
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 0
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_QUANTITY").count() == 1

    def test_negative_stock_flagged_not_quarantined(self, spark):
        df = self._make_inv(spark, quantity="-5")
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 1
        assert clean.filter(F.col("negative_stock")).count() == 1
        assert quarantine.count() == 0

    def _make_inv_rows(self, spark, rows):
        """rows: list of (product_id, warehouse, quantity, updated_at)."""
        schema = StructType(
            [
                StructField("product_id", StringType(), True),
                StructField("warehouse", StringType(), True),
                StructField("quantity", StringType(), True),
                StructField("updated_at", StringType(), True),
                StructField("_ingested_at", StringType(), True),
                StructField("_source_file", StringType(), True),
            ]
        )
        data = [(p, w, q, u, "2026-07-12T09:00:00Z", "test") for p, w, q, u in rows]
        return spark.createDataFrame(data, schema=schema)

    def test_duplicate_snapshots_keep_latest(self, spark):
        df = self._make_inv_rows(
            spark,
            [
                ("SKU-001", "tokyo", "100", "2026-07-12T01:00:00Z"),
                ("SKU-001", "tokyo", "30", "2026-07-12T02:00:00Z"),
            ],
        )
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 1
        assert clean.first()["quantity"] == 30
        dup = quarantine.filter(F.col("_quarantine_reason") == "DUPLICATE_INVENTORY")
        assert dup.count() == 1
        assert dup.first()["quantity"] == "100"

    def test_same_product_different_warehouse_both_kept(self, spark):
        df = self._make_inv_rows(
            spark,
            [
                ("SKU-001", "tokyo", "100", "2026-07-12T01:00:00Z"),
                ("SKU-001", "osaka", "30", "2026-07-12T02:00:00Z"),
            ],
        )
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 2
        assert quarantine.count() == 0

    def test_same_timestamp_keeps_smaller_quantity(self, spark):
        df = self._make_inv_rows(
            spark,
            [
                ("SKU-001", "tokyo", "100", "2026-07-12T01:00:00Z"),
                ("SKU-001", "tokyo", "30", "2026-07-12T01:00:00Z"),
            ],
        )
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 1
        assert clean.first()["quantity"] == 30
        assert quarantine.filter(F.col("_quarantine_reason") == "DUPLICATE_INVENTORY").count() == 1

    def test_invalid_latest_row_leaves_older_valid_row(self, spark):
        df = self._make_inv_rows(
            spark,
            [
                ("SKU-001", "tokyo", "100", "2026-07-12T01:00:00Z"),
                ("SKU-001", "tokyo", "30", "BAD"),
            ],
        )
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 1
        assert clean.first()["quantity"] == 100
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_TIMESTAMP").count() == 1

    def test_latest_negative_row_wins_and_is_flagged(self, spark):
        df = self._make_inv_rows(
            spark,
            [
                ("SKU-001", "tokyo", "100", "2026-07-12T01:00:00Z"),
                ("SKU-001", "tokyo", "-5", "2026-07-12T02:00:00Z"),
            ],
        )
        clean, quarantine = validate_inventory(df)
        assert clean.count() == 1
        row = clean.first()
        assert row["quantity"] == -5
        assert row["negative_stock"] is True
        assert quarantine.filter(F.col("_quarantine_reason") == "DUPLICATE_INVENTORY").count() == 1


# ---------------------------------------------------------------------------
# Price Events
# ---------------------------------------------------------------------------


class TestPriceEventsValidation:
    def _make_pe(self, spark, **overrides):
        defaults = {
            "product_id": "SKU-001",
            "old_price": "1000",
            "new_price": "1200",
            "changed_at": "2026-07-12T01:00:00Z",
            "source": "pricing-service",
            "_ingested_at": "2026-07-12T09:00:00Z",
            "_source_file": "test",
        }
        defaults.update(overrides)
        schema = StructType([StructField(k, StringType(), True) for k in defaults])
        return spark.createDataFrame([defaults], schema=schema)

    def test_null_product_id_quarantined(self, spark):
        df = self._make_pe(spark, product_id=None)
        clean, quarantine = validate_price_events(df)
        assert quarantine.filter(F.col("_quarantine_reason") == "MISSING_PRODUCT_ID").count() == 1

    def test_zero_old_price_quarantined(self, spark):
        df = self._make_pe(spark, old_price="0")
        clean, quarantine = validate_price_events(df)
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_OLD_PRICE").count() == 1

    def test_invalid_timestamp_quarantined(self, spark):
        df = self._make_pe(spark, changed_at="INVALID")
        clean, quarantine = validate_price_events(df)
        assert quarantine.filter(F.col("_quarantine_reason") == "INVALID_TIMESTAMP").count() == 1

    def test_valid_event_passes(self, spark):
        df = self._make_pe(spark)
        clean, quarantine = validate_price_events(df)
        assert clean.count() == 1
        assert quarantine.count() == 0
