"""Tests for app/databricks_client.py: route switching, local fallback and KPI summary.

No real Databricks connection is made; module-level query functions are replaced with monkeypatch.
The module is loaded by path so the tests do not depend on the repo root being on sys.path.
"""

import importlib.util
from pathlib import Path

import pandas as pd
import pytest

MODULE_PATH = Path(__file__).resolve().parents[1] / "app" / "databricks_client.py"


@pytest.fixture
def client(monkeypatch):
    monkeypatch.delenv("DATABRICKS_HOST", raising=False)
    spec = importlib.util.spec_from_file_location("databricks_client_under_test", MODULE_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _patch_tables(monkeypatch, client, tables):
    """Make _query_local return tables[name] (empty DataFrame when absent)."""
    monkeypatch.setattr(client, "_query_local", lambda table: tables.get(table, pd.DataFrame()))


def test_local_route_when_host_unset(client, monkeypatch):
    local_calls = []

    def fake_local(table):
        local_calls.append(table)
        return pd.DataFrame({"x": [1]})

    def fail_databricks(sql_query):
        raise AssertionError("_query_databricks must not be called without DATABRICKS_HOST")

    monkeypatch.setattr(client, "_query_local", fake_local)
    monkeypatch.setattr(client, "_query_databricks", fail_databricks)

    assert client._use_databricks() is False
    client.fetch_daily_revenue()
    client.fetch_inventory_risk()
    client.fetch_price_anomalies()

    assert local_calls == ["daily_revenue", "inventory_risk", "price_anomalies"]


def test_databricks_route_when_host_set(client, monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.cloud.databricks.com")
    queries = []

    def fake_databricks(sql_query):
        queries.append(sql_query)
        return pd.DataFrame({"x": [1]})

    def fail_local(table):
        raise AssertionError("_query_local must not be called with DATABRICKS_HOST")

    monkeypatch.setattr(client, "_query_databricks", fake_databricks)
    monkeypatch.setattr(client, "_query_local", fail_local)

    assert client._use_databricks() is True
    client.fetch_daily_revenue()
    client.fetch_inventory_risk()
    client.fetch_price_anomalies()

    assert len(queries) == 3
    assert "gold.daily_revenue" in queries[0]
    assert "gold.inventory_risk" in queries[1]
    assert "gold.price_anomalies" in queries[2]


def test_empty_host_uses_local_route(client, monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "")
    assert client._use_databricks() is False


def test_query_local_returns_empty_dataframe_when_parquet_missing(client, monkeypatch, tmp_path):
    monkeypatch.setattr(
        client, "_local_gold_path", lambda table: str(tmp_path / f"{table}.parquet")
    )

    result = client._query_local("daily_revenue")

    assert isinstance(result, pd.DataFrame)
    assert result.empty


def test_query_local_reads_parquet_when_present(client, monkeypatch, tmp_path):
    expected = pd.DataFrame({"product_id": ["p1", "p2"], "risk_level": ["LOW", "HIGH"]})
    expected.to_parquet(tmp_path / "inventory_risk.parquet")
    monkeypatch.setattr(
        client, "_local_gold_path", lambda table: str(tmp_path / f"{table}.parquet")
    )

    result = client._query_local("inventory_risk")

    pd.testing.assert_frame_equal(result, expected)


def test_fetch_functions_return_empty_dataframe_when_parquet_missing(client, monkeypatch, tmp_path):
    monkeypatch.setattr(
        client, "_local_gold_path", lambda table: str(tmp_path / f"{table}.parquet")
    )

    assert client.fetch_daily_revenue().empty
    assert client.fetch_inventory_risk().empty
    assert client.fetch_price_anomalies().empty


def test_kpi_summary_sums_only_latest_date_revenue(client, monkeypatch):
    revenue = pd.DataFrame(
        {
            "date": ["2026-01-01", "2026-01-02", "2026-01-02", "2026-01-01"],
            "channel": ["web", "web", "app", "app"],
            "gross_revenue": [100.0, 30.0, 20.5, 999.0],
        }
    )
    _patch_tables(monkeypatch, client, {"daily_revenue": revenue})

    summary = client.fetch_kpi_summary()

    assert summary["revenue_today"] == pytest.approx(50.5)


def test_kpi_summary_sums_all_revenue_without_date_column(client, monkeypatch):
    revenue = pd.DataFrame({"gross_revenue": [10.0, 20.0, 5.0]})
    _patch_tables(monkeypatch, client, {"daily_revenue": revenue})

    assert client.fetch_kpi_summary()["revenue_today"] == pytest.approx(35.0)


def test_kpi_summary_revenue_zero_without_gross_revenue_column(client, monkeypatch):
    revenue = pd.DataFrame({"date": ["2026-01-01"], "channel": ["web"]})
    _patch_tables(monkeypatch, client, {"daily_revenue": revenue})

    assert client.fetch_kpi_summary()["revenue_today"] == 0.0


def test_kpi_summary_counts_only_critical_and_high(client, monkeypatch):
    risk = pd.DataFrame(
        {
            "product_id": ["a", "b", "c", "d", "e", "f"],
            "risk_level": ["CRITICAL", "HIGH", "MEDIUM", "LOW", "CRITICAL", "OK"],
        }
    )
    _patch_tables(monkeypatch, client, {"inventory_risk": risk})

    assert client.fetch_kpi_summary()["at_risk_skus"] == 3


def test_kpi_summary_at_risk_zero_without_risk_level_column(client, monkeypatch):
    risk = pd.DataFrame({"product_id": ["a", "b"]})
    _patch_tables(monkeypatch, client, {"inventory_risk": risk})

    assert client.fetch_kpi_summary()["at_risk_skus"] == 0


def test_kpi_summary_counts_anomaly_rows(client, monkeypatch):
    anomalies = pd.DataFrame({"product_id": ["a", "b", "c"], "price_change_ratio": [0.5, -0.6, 2]})
    _patch_tables(monkeypatch, client, {"price_anomalies": anomalies})

    assert client.fetch_kpi_summary()["price_anomalies"] == 3


def test_kpi_summary_returns_zeros_when_all_empty(client, monkeypatch):
    _patch_tables(monkeypatch, client, {})

    assert client.fetch_kpi_summary() == {
        "revenue_today": 0.0,
        "at_risk_skus": 0,
        "price_anomalies": 0,
    }


def test_kpi_summary_uses_databricks_route_when_host_set(client, monkeypatch):
    monkeypatch.setenv("DATABRICKS_HOST", "https://example.cloud.databricks.com")

    def fake_databricks(sql_query):
        if "gold.daily_revenue" in sql_query:
            return pd.DataFrame({"date": ["2026-01-02"], "gross_revenue": [12.0]})
        if "gold.inventory_risk" in sql_query:
            return pd.DataFrame({"risk_level": ["HIGH", "LOW"]})
        return pd.DataFrame({"product_id": ["a"]})

    monkeypatch.setattr(client, "_query_databricks", fake_databricks)

    assert client.fetch_kpi_summary() == {
        "revenue_today": 12.0,
        "at_risk_skus": 1,
        "price_anomalies": 1,
    }
