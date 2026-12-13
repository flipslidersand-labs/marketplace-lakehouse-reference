"""
Gold layer acceptance tests.

Focus: business metric correctness — revenue calculation, inventory risk
classification, price anomaly thresholds.
"""

import os
import sys

import pytest
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from marketplace_lakehouse.gold import (
    build_daily_revenue,
    build_inventory_risk,
    build_price_anomalies,
)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("quantity", LongType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("ordered_at", TimestampType(), True),
        StructField("_ingested_at", StringType(), True),
        StructField("_source_file", StringType(), True),
    ]
)

INVENTORY_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("warehouse", StringType(), True),
        StructField("quantity", LongType(), True),
        StructField("updated_at", TimestampType(), True),
        StructField("negative_stock", BooleanType(), True),
        StructField("_ingested_at", StringType(), True),
        StructField("_source_file", StringType(), True),
    ]
)

PRICE_SCHEMA = StructType(
    [
        StructField("product_id", StringType(), True),
        StructField("old_price", DoubleType(), True),
        StructField("new_price", DoubleType(), True),
        StructField("changed_at", TimestampType(), True),
        StructField("source", StringType(), True),
        StructField("_ingested_at", StringType(), True),
        StructField("_source_file", StringType(), True),
    ]
)


def make_orders(spark, rows):
    return spark.createDataFrame(rows, schema=ORDERS_SCHEMA)


def make_inventory(spark, rows):
    return spark.createDataFrame(rows, schema=INVENTORY_SCHEMA)


def make_price_events(spark, rows):
    return spark.createDataFrame(rows, schema=PRICE_SCHEMA)


def _ts(s):
    from datetime import datetime

    return datetime.fromisoformat(s.replace("Z", "+00:00"))


# ---------------------------------------------------------------------------
# Daily Revenue
# ---------------------------------------------------------------------------


class TestDailyRevenue:
    def _run(self, spark, rows, tmp_path):
        orders = make_orders(spark, rows)
        delta_path = str(tmp_path / "silver_orders")
        orders.write.format("delta").mode("overwrite").save(delta_path)
        out_path = str(tmp_path / "gold_revenue")
        revenue = build_daily_revenue(spark, delta_path, out_path)
        return revenue

    def test_revenue_calculation(self, spark, tmp_path):
        rows = [
            ("ORD-001", "SKU-001", "web", 2, 1200.0, _ts("2026-07-12T01:00:00Z"), "t", "f"),
            ("ORD-002", "SKU-002", "web", 3, 800.0, _ts("2026-07-12T02:00:00Z"), "t", "f"),
        ]
        revenue = self._run(spark, rows, tmp_path)
        total = revenue.agg(F.sum("gross_revenue")).first()[0]
        assert total == pytest.approx(2 * 1200 + 3 * 800)

    def test_duplicate_orders_do_not_inflate_revenue(self, spark, tmp_path):
        # Silver already deduped; if only one record is in Silver, revenue is correct
        rows = [
            ("ORD-001", "SKU-001", "web", 2, 1200.0, _ts("2026-07-12T01:00:00Z"), "t", "f"),
        ]
        revenue = self._run(spark, rows, tmp_path)
        total = revenue.agg(F.sum("gross_revenue")).first()[0]
        assert total == pytest.approx(2400.0)

    def test_revenue_grouped_by_channel(self, spark, tmp_path):
        rows = [
            ("ORD-001", "SKU-001", "web", 1, 1000.0, _ts("2026-07-12T01:00:00Z"), "t", "f"),
            ("ORD-002", "SKU-002", "mobile", 1, 2000.0, _ts("2026-07-12T01:00:00Z"), "t", "f"),
        ]
        revenue = self._run(spark, rows, tmp_path)
        channels = {r["channel"] for r in revenue.collect()}
        assert "web" in channels
        assert "mobile" in channels


# ---------------------------------------------------------------------------
# Inventory Risk
# ---------------------------------------------------------------------------


class TestInventoryRisk:
    def _run(self, spark, order_rows, inv_rows, tmp_path):
        orders = make_orders(spark, order_rows)
        inventory = make_inventory(spark, inv_rows)
        orders_path = str(tmp_path / "silver_orders")
        inv_path = str(tmp_path / "silver_inventory")
        out_path = str(tmp_path / "gold_risk")
        orders.write.format("delta").mode("overwrite").save(orders_path)
        inventory.write.format("delta").mode("overwrite").save(inv_path)
        risk = build_inventory_risk(spark, orders_path, inv_path, out_path)
        return risk

    def test_days_of_stock_calculation(self, spark, tmp_path):
        # 10 units sold over 1 day → avg_daily_sales=10; stock=50 → days=5
        order_rows = [
            ("ORD-001", "SKU-001", "web", 10, 1000.0, _ts("2026-07-12T00:00:00Z"), "t", "f"),
        ]
        inv_rows = [
            ("SKU-001", "tokyo", 50, _ts("2026-07-12T00:00:00Z"), None, "t", "f"),
        ]
        risk = self._run(spark, order_rows, inv_rows, tmp_path)
        row = risk.filter(F.col("product_id") == "SKU-001").first()
        assert row["days_of_stock"] == pytest.approx(5.0)

    def test_zero_sales_velocity_does_not_crash(self, spark, tmp_path):
        # Product has stock but no order history
        inv_rows = [
            ("SKU-999", "tokyo", 100, _ts("2026-07-12T00:00:00Z"), None, "t", "f"),
        ]
        risk = self._run(spark, [], inv_rows, tmp_path)
        row = risk.filter(F.col("product_id") == "SKU-999").first()
        assert row is not None
        assert row["days_of_stock"] is None
        assert row["risk_level"] == "NORMAL"

    def test_critical_risk_classification(self, spark, tmp_path):
        # stock=20, avg_daily_sales=10 → days=2 → CRITICAL
        order_rows = [
            ("ORD-001", "SKU-001", "web", 10, 1000.0, _ts("2026-07-12T00:00:00Z"), "t", "f"),
        ]
        inv_rows = [
            ("SKU-001", "tokyo", 20, _ts("2026-07-12T00:00:00Z"), None, "t", "f"),
        ]
        risk = self._run(spark, order_rows, inv_rows, tmp_path)
        row = risk.filter(F.col("product_id") == "SKU-001").first()
        assert row["risk_level"] == "CRITICAL"

    def test_high_risk_classification(self, spark, tmp_path):
        # stock=50, avg_daily_sales=10 → days=5 → HIGH
        order_rows = [
            ("ORD-001", "SKU-001", "web", 10, 1000.0, _ts("2026-07-12T00:00:00Z"), "t", "f"),
        ]
        inv_rows = [
            ("SKU-001", "tokyo", 50, _ts("2026-07-12T00:00:00Z"), None, "t", "f"),
        ]
        risk = self._run(spark, order_rows, inv_rows, tmp_path)
        row = risk.filter(F.col("product_id") == "SKU-001").first()
        assert row["risk_level"] == "HIGH"

    def test_normal_risk_classification(self, spark, tmp_path):
        # stock=700, avg_daily_sales=10 → days=70 → NORMAL
        order_rows = [
            ("ORD-001", "SKU-001", "web", 10, 1000.0, _ts("2026-07-12T00:00:00Z"), "t", "f"),
        ]
        inv_rows = [
            ("SKU-001", "tokyo", 700, _ts("2026-07-12T00:00:00Z"), None, "t", "f"),
        ]
        risk = self._run(spark, order_rows, inv_rows, tmp_path)
        row = risk.filter(F.col("product_id") == "SKU-001").first()
        assert row["risk_level"] == "NORMAL"

    # --- Boundary / edge cases (#31) -------------------------------------
    # 負在庫・0 以下合計の仕様は未確定。以下の負在庫・欠落系は現状の挙動を固定する
    # 特性テストであり、望ましい仕様を表すものではない。

    @staticmethod
    def _sale(order_id, qty, ts, product="SKU-001"):
        return (order_id, product, "web", qty, 1000.0, _ts(ts), "t", "f")

    @staticmethod
    def _stock(qty, warehouse="tokyo", product="SKU-001"):
        return (product, warehouse, qty, _ts("2026-07-12T12:00:00Z"), None, "t", "f")

    def _risk_row(self, spark, order_rows, inv_rows, tmp_path, product="SKU-001"):
        risk = self._run(spark, order_rows, inv_rows, tmp_path)
        return risk.filter(F.col("product_id") == product).first()

    def test_exactly_3_days_is_high_not_critical(self, spark, tmp_path):
        # stock=30, avg=10 → days=3.0。CRITICAL は days < 3 なので境界は HIGH
        orders = [self._sale("ORD-001", 10, "2026-07-12T12:00:00Z")]
        row = self._risk_row(spark, orders, [self._stock(30)], tmp_path)
        assert row["days_of_stock"] == pytest.approx(3.0)
        assert row["risk_level"] == "HIGH"

    def test_exactly_7_days_is_normal_not_high(self, spark, tmp_path):
        # stock=70, avg=10 → days=7.0。HIGH は days < 7 なので境界は NORMAL
        orders = [self._sale("ORD-001", 10, "2026-07-12T12:00:00Z")]
        row = self._risk_row(spark, orders, [self._stock(70)], tmp_path)
        assert row["days_of_stock"] == pytest.approx(7.0)
        assert row["risk_level"] == "NORMAL"

    def test_zero_stock_with_sales_is_critical(self, spark, tmp_path):
        # 現状の挙動を固定。仕様は未確定: 在庫 0 で売上ありなら days_of_stock=0 で CRITICAL
        orders = [self._sale("ORD-001", 10, "2026-07-12T12:00:00Z")]
        row = self._risk_row(spark, orders, [self._stock(0)], tmp_path)
        assert row["days_of_stock"] == pytest.approx(0.0)
        assert row["risk_level"] == "CRITICAL"

    def test_negative_stock_with_sales_characterization(self, spark, tmp_path):
        # 現状の挙動を固定。仕様は未確定: 負在庫は負の days_of_stock になり CRITICAL
        orders = [self._sale("ORD-001", 10, "2026-07-12T12:00:00Z")]
        row = self._risk_row(spark, orders, [self._stock(-10)], tmp_path)
        assert row["current_quantity"] == -10
        assert row["days_of_stock"] == pytest.approx(-1.0)
        assert row["risk_level"] == "CRITICAL"

    def test_negative_stock_without_sales_characterization(self, spark, tmp_path):
        # 現状の挙動を固定。仕様は未確定: 売上なしなら days_of_stock は null で NORMAL
        row = self._risk_row(spark, [], [self._stock(-10)], tmp_path)
        assert row["current_quantity"] == -10
        assert row["days_of_stock"] is None
        assert row["risk_level"] == "NORMAL"

    def test_stock_summed_across_warehouses(self, spark, tmp_path):
        inv = [self._stock(20, "tokyo"), self._stock(30, "osaka")]
        orders = [self._sale("ORD-001", 10, "2026-07-12T12:00:00Z")]
        row = self._risk_row(spark, orders, inv, tmp_path)
        assert row["current_quantity"] == 50
        assert row["days_of_stock"] == pytest.approx(5.0)

    def test_avg_daily_sales_over_multiple_days(self, spark, tmp_path):
        # 2 日に 10 と 20 → 合計 30 / active_days 2 = 15
        orders = [
            self._sale("ORD-001", 10, "2026-07-12T12:00:00Z"),
            self._sale("ORD-002", 20, "2026-07-13T12:00:00Z"),
        ]
        row = self._risk_row(spark, orders, [self._stock(30)], tmp_path)
        assert row["avg_daily_sales"] == pytest.approx(15.0)
        assert row["days_of_stock"] == pytest.approx(2.0)

    def test_same_day_orders_count_as_one_active_day(self, spark, tmp_path):
        # 同日 2 件 (10 + 20) → active_days=1 なので平均は 30
        # 時刻は UTC-8〜UTC+10 のどのセッション TZ でも同じ日に入る値にする
        orders = [
            self._sale("ORD-001", 10, "2026-07-12T09:00:00Z"),
            self._sale("ORD-002", 20, "2026-07-12T12:00:00Z"),
        ]
        row = self._risk_row(spark, orders, [self._stock(30)], tmp_path)
        assert row["avg_daily_sales"] == pytest.approx(30.0)
        assert row["days_of_stock"] == pytest.approx(1.0)

    def test_product_with_sales_but_no_inventory_row_is_absent(self, spark, tmp_path):
        # 現状の挙動を固定。仕様は未確定: join の起点が在庫側なので出力に出ない
        orders = [
            self._sale("ORD-001", 10, "2026-07-12T12:00:00Z", product="SKU-001"),
            self._sale("ORD-002", 10, "2026-07-12T12:00:00Z", product="SKU-GHOST"),
        ]
        risk = self._run(spark, orders, [self._stock(50)], tmp_path)
        ids = {r["product_id"] for r in risk.collect()}
        assert ids == {"SKU-001"}


# ---------------------------------------------------------------------------
# Price Anomalies
# ---------------------------------------------------------------------------


class TestPriceAnomalies:
    def _run(self, spark, rows, tmp_path):
        events = make_price_events(spark, rows)
        events_path = str(tmp_path / "silver_price_events")
        out_path = str(tmp_path / "gold_anomalies")
        events.write.format("delta").mode("overwrite").save(events_path)
        anomalies = build_price_anomalies(spark, events_path, out_path)
        return anomalies

    def test_positive_spike_flagged(self, spark, tmp_path):
        # +50% change → should be flagged
        rows = [
            ("SKU-001", 1000.0, 1500.0, _ts("2026-07-12T01:00:00Z"), "pricing-service", "t", "f"),
        ]
        anomalies = self._run(spark, rows, tmp_path)
        assert anomalies.count() == 1
        row = anomalies.first()
        assert row["price_change_ratio"] == pytest.approx(0.5)

    def test_negative_drop_flagged(self, spark, tmp_path):
        # -40% change → should be flagged
        rows = [
            ("SKU-001", 1000.0, 600.0, _ts("2026-07-12T01:00:00Z"), "pricing-service", "t", "f"),
        ]
        anomalies = self._run(spark, rows, tmp_path)
        assert anomalies.count() == 1
        row = anomalies.first()
        assert row["price_change_ratio"] == pytest.approx(-0.4)

    def test_small_change_not_flagged(self, spark, tmp_path):
        # +10% change → below threshold, should not be flagged
        rows = [
            ("SKU-001", 1000.0, 1100.0, _ts("2026-07-12T01:00:00Z"), "pricing-service", "t", "f"),
        ]
        anomalies = self._run(spark, rows, tmp_path)
        assert anomalies.count() == 0

    def test_exactly_threshold_is_flagged(self, spark, tmp_path):
        # exactly +30% → flagged (>= threshold)
        rows = [
            ("SKU-001", 1000.0, 1300.0, _ts("2026-07-12T01:00:00Z"), "pricing-service", "t", "f"),
        ]
        anomalies = self._run(spark, rows, tmp_path)
        assert anomalies.count() == 1

    @staticmethod
    def _event(old, new, product="SKU-001"):
        return (product, old, new, _ts("2026-07-12T01:00:00Z"), "pricing-service", "t", "f")

    # --- characterization: old_price が 0 / NULL (Gold 単体に防御は無い) ---
    # 現状の挙動を固定する。仕様は未確定(Silver の quarantine に依存)。

    def test_characterization_old_price_zero_is_dropped_without_error(self, spark, tmp_path):
        # Spark(ANSI off) では x/0.0 は NULL になり、NULL は filter で落ちる。
        # 0 → 非0 の値上げは本来「異常」と見なせるが、現状は出力に出ない。
        anomalies = self._run(spark, [self._event(0.0, 100.0)], tmp_path)
        assert anomalies.count() == 0

    def test_characterization_old_price_zero_and_new_zero_is_dropped(self, spark, tmp_path):
        # 0/0 も NULL になり出力に出ない
        anomalies = self._run(spark, [self._event(0.0, 0.0)], tmp_path)
        assert anomalies.count() == 0

    def test_characterization_old_price_null_is_dropped(self, spark, tmp_path):
        anomalies = self._run(spark, [self._event(None, 100.0)], tmp_path)
        assert anomalies.count() == 0

    def test_characterization_new_price_null_is_dropped(self, spark, tmp_path):
        anomalies = self._run(spark, [self._event(100.0, None)], tmp_path)
        assert anomalies.count() == 0

    def test_zero_or_null_old_price_does_not_hide_valid_anomaly(self, spark, tmp_path):
        rows = [
            self._event(0.0, 100.0, product="SKU-ZERO"),
            self._event(None, 100.0, product="SKU-NULL"),
            self._event(1000.0, 1500.0, product="SKU-OK"),
        ]
        anomalies = self._run(spark, rows, tmp_path)
        assert [r["product_id"] for r in anomalies.collect()] == ["SKU-OK"]

    # --- 閾値 0.30 付近の浮動小数点 ---

    @pytest.mark.parametrize(
        ("old", "new"),
        [
            (10.0, 13.0),  # 比率はちょうど 0.3
            (100.0, 70.0),  # 比率はちょうど -0.3(abs で比較)
            (0.7, 0.91),  # 比率は 0.3000000000000001(閾値の直上)
            (0.3, 0.39),  # 比率は 0.3000000000000001(閾値の直上)
            (1000.0, 1300.01),  # 0.30001
            (1000.0, 699.99),  # -0.30001
        ],
    )
    def test_ratio_at_or_just_above_threshold_is_flagged(self, spark, tmp_path, old, new):
        anomalies = self._run(spark, [self._event(old, new)], tmp_path)
        assert anomalies.count() == 1

    @pytest.mark.parametrize(
        ("old", "new"),
        [
            (1000.0, 1299.99),  # 0.29999
            (1000.0, 700.01),  # -0.29999
            (1000.0, 1299.9999999999998),  # 0.29999999999999977
        ],
    )
    def test_ratio_just_below_threshold_is_not_flagged(self, spark, tmp_path, old, new):
        anomalies = self._run(spark, [self._event(old, new)], tmp_path)
        assert anomalies.count() == 0

    def test_characterization_float_error_pushes_exact_30_percent_below_threshold(
        self, spark, tmp_path
    ):
        # 1.1 → 1.43 は数学的にはちょうど +30% だが、double の表現誤差で
        # 比率が 0.2999999999999998 になり、閾値を下回って flagged されない。
        # 比較に許容誤差(epsilon)や Decimal を使っていないことの現状固定。
        anomalies = self._run(spark, [self._event(1.1, 1.43)], tmp_path)
        assert anomalies.count() == 0
