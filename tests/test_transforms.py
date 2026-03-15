"""Tests unitarios del pipeline de transformación.

Cobertura principal:
- deduplicación por clave de negocio,
- descarte de registros inválidos,
- filtro incremental,
- derivación de partición por fecha,
- mock de cliente API basado en archivo temporal.
"""

import json

import pandas as pd

from src.api_client import load_orders_from_json
from src.transforms import (
    add_partition_column,
    filter_orders_since,
    orders_to_dataframe,
    remove_duplicates,
)


def test_remove_duplicates():
    """Verifica que duplicados por order_id+sku se reduzcan a una sola fila."""
    df = pd.DataFrame(
        {
            "order_id": ["1", "1", "2"],
            "sku": ["a", "a", "b"],
            "qty": [1, 1, 2],
            "price": [10.0, 10.0, 5.0],
        }
    )
    result = remove_duplicates(df)
    assert len(result) == 2


def test_orders_to_dataframe_discards_invalid_records():
    """Valida que órdenes/items inválidos se descarten durante flatten."""
    orders = [
        {
            "order_id": "o_1",
            "user_id": "u_1",
            "amount": 100,
            "currency": "USD",
            "created_at": "2025-08-20T10:00:00Z",
            "items": [{"sku": "p_1", "qty": 1, "price": 100}],
            "metadata": {"source": "api", "promo": None},
        },
        {
            "order_id": "o_bad_no_items",
            "user_id": "u_2",
            "amount": 50,
            "currency": "USD",
            "created_at": "2025-08-20T10:05:00Z",
            "items": [],
        },
        {
            "order_id": "o_bad_item",
            "user_id": "u_3",
            "amount": 30,
            "currency": "USD",
            "created_at": "2025-08-20T10:10:00Z",
            "items": [{"sku": "p_2", "qty": 1}],
        },
    ]

    df = orders_to_dataframe(orders)
    assert len(df) == 1
    assert set(df.columns) >= {
        "order_id",
        "user_id",
        "sku",
        "qty",
        "price",
        "created_at",
    }


def test_filter_orders_since():
    """Comprueba que el filtro incremental conserve solo órdenes >= since."""
    orders = [
        {"order_id": "o_1", "created_at": "2025-08-20T10:00:00Z"},
        {"order_id": "o_2", "created_at": "2025-08-21T10:00:00Z"},
        {"order_id": "o_3", "created_at": None},
    ]
    result = filter_orders_since(orders, since="2025-08-21T00:00:00Z")
    assert [o["order_id"] for o in result] == ["o_2"]


def test_add_partition_column():
    """Confirma derivación correcta de columna date (YYYY-MM-DD)."""
    df = pd.DataFrame(
        {
            "order_id": ["o_1"],
            "sku": ["p_1"],
            "created_at": ["2025-08-20T15:23:10Z"],
        }
    )
    result = add_partition_column(df)
    assert result.loc[0, "date"] == "2025-08-20"


def test_api_client_mock_with_temp_json(tmp_path):
    """Mockea la fuente API con archivo temporal y valida carga exitosa."""
    payload = [{"order_id": "o_1"}, {"order_id": "o_2"}]
    p = tmp_path / "orders.json"
    p.write_text(json.dumps(payload), encoding="utf-8")

    result = load_orders_from_json(str(p), retries=1, retry_delay=0)
    assert len(result) == 2