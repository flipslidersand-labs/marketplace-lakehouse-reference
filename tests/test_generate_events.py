"""generate_events の件数・スキーマ・欠陥注入・書き出しをシード固定で検証する。"""

import csv
import json
import random

import pytest

from generator import generate_events as g

SEED = 20240601
N_LARGE = 2000

ORDER_KEYS = {"order_id", "product_id", "channel", "quantity", "unit_price", "ordered_at"}
INVENTORY_KEYS = {"product_id", "warehouse", "quantity", "updated_at"}
PRICE_KEYS = {"product_id", "old_price", "new_price", "changed_at", "source"}
TS_COLUMNS = {"ordered_at", "updated_at", "changed_at"}


def _is_bad_ts(value) -> bool:
    return not (isinstance(value, str) and value.endswith("Z") and value[:4].isdigit())


def _order_is_defective(o: dict) -> bool:
    if set(o) != ORDER_KEYS:
        return True
    return (
        o["order_id"] is None
        or o["product_id"] is None
        or o["quantity"] <= 0
        or o["unit_price"] == 0
        or _is_bad_ts(o["ordered_at"])
    )


def _inventory_is_defective(r: dict) -> bool:
    return set(r) != INVENTORY_KEYS or r["product_id"] is None or _is_bad_ts(r["updated_at"])


def _price_is_defective(e: dict) -> bool:
    return e["product_id"] is None or e["old_price"] == 0 or _is_bad_ts(e["changed_at"])


def _without_ts(rows: list[dict]) -> list[dict]:
    return [{k: v for k, v in r.items() if k not in TS_COLUMNS} for r in rows]


@pytest.fixture(autouse=True)
def _seed():
    random.seed(SEED)


@pytest.mark.parametrize(
    "func,n",
    [(g.generate_orders, 50), (g.generate_inventory, 30), (g.generate_price_events, 40)],
)
def test_generate_returns_requested_count(func, n):
    assert len(func(n)) == n


def test_orders_clean_rows_have_expected_keys():
    orders = g.generate_orders(N_LARGE)
    clean = [o for o in orders if not _order_is_defective(o)]
    assert clean
    assert all(set(o) == ORDER_KEYS for o in clean)
    assert all(o["order_id"].startswith("ORD-") for o in clean)
    assert all(o["product_id"] in g.PRODUCTS and o["channel"] in g.CHANNELS for o in clean)


def test_orders_inject_defects_and_duplicates():
    orders = g.generate_orders(N_LARGE)
    defective = [o for o in orders if _order_is_defective(o)]
    # 注入率は約 8%。乱数の版差で壊れないよう広い幅で見る
    assert 0.03 * N_LARGE < len(defective) < 0.15 * N_LARGE
    ids = [o["order_id"] for o in orders if o["order_id"] is not None]
    assert len(ids) > len(set(ids)), "重複 order_id が 1 件も無い"
    assert any(o["order_id"] is None for o in orders)
    assert any("extra_field" in o for o in orders)


def test_inventory_clean_rows_and_defects():
    rows = g.generate_inventory(N_LARGE)
    clean = [r for r in rows if not _inventory_is_defective(r)]
    assert clean
    assert all(r["warehouse"] in g.WAREHOUSES and -5 <= r["quantity"] <= 300 for r in clean)
    defective = [r for r in rows if _inventory_is_defective(r)]
    assert 0.03 * N_LARGE < len(defective) < 0.20 * N_LARGE
    assert any(r["product_id"] is None for r in rows)
    assert any("warehouse" not in r for r in rows)
    assert any(r["updated_at"] == "BAD-TIMESTAMP" for r in rows)


def test_price_events_clean_rows_and_defects():
    events = g.generate_price_events(N_LARGE)
    clean = [e for e in events if not _price_is_defective(e)]
    assert clean
    assert all(set(e) == PRICE_KEYS and e["source"] == "pricing-service" for e in clean)
    defective = [e for e in events if _price_is_defective(e)]
    assert 0.03 * N_LARGE < len(defective) < 0.15 * N_LARGE
    assert any(e["product_id"] is None for e in events)
    assert any(e["old_price"] == 0 for e in events)
    assert any(e["changed_at"] == "INVALID" for e in events)


@pytest.mark.parametrize("func", [g.generate_orders, g.generate_inventory, g.generate_price_events])
def test_same_seed_gives_same_rows_except_timestamps(func):
    random.seed(SEED)
    first = func(300)
    random.seed(SEED)
    second = func(300)
    assert _without_ts(first) == _without_ts(second)


def test_write_orders_roundtrip(tmp_path):
    orders = g.generate_orders(100)
    path = tmp_path / "orders.jsonl"
    g.write_orders(orders, str(path))
    loaded = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert len(loaded) == 100
    assert loaded == orders


def test_write_inventory_roundtrip(tmp_path):
    rows = g.generate_inventory(100)
    path = tmp_path / "inventory.csv"
    g.write_inventory(rows, str(path))
    with open(path, newline="", encoding="utf-8") as f:
        loaded = list(csv.DictReader(f))
    assert len(loaded) == 100
    assert list(loaded[0]) == ["product_id", "warehouse", "quantity", "updated_at"]


def test_write_inventory_empty_creates_no_file(tmp_path):
    path = tmp_path / "inventory.csv"
    g.write_inventory([], str(path))
    assert not path.exists()


def test_write_price_events_roundtrip(tmp_path):
    events = g.generate_price_events(60)
    path = tmp_path / "price_events.jsonl"
    g.write_price_events(events, str(path))
    loaded = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines()]
    assert len(loaded) == 60
    assert loaded == events
