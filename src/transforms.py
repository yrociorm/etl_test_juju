"""Transformaciones del pipeline ETL para órdenes.

Este módulo concentra reglas de negocio de la capa de transformación:
- filtro incremental por fecha de creación,
- validación de estructura mínima,
- normalización de órdenes a nivel item,
- deduplicación por clave de negocio,
- derivación de columna de partición temporal.
"""

import logging
from typing import Optional

import pandas as pd


def filter_orders_since(orders_json, since: Optional[str] = None):
    """Filtra órdenes por fecha de creación (`created_at >= since`).

    Args:
        orders_json: Lista de órdenes en formato dict.
        since: Fecha/hora umbral en formato ISO8601 UTC.

    Returns:
        list[dict]: Órdenes que cumplen el criterio incremental.
    """
    if not since:
        return orders_json

    since_dt = pd.to_datetime(since, utc=True, errors="raise")
    filtered = []

    for order in orders_json:
        created_at = order.get("created_at")
        if not created_at:
            continue

        created_at_dt = pd.to_datetime(created_at, utc=True, errors="coerce")
        if pd.notna(created_at_dt) and created_at_dt >= since_dt:
            filtered.append(order)

    return filtered


def _is_valid_order(order):
    """Valida estructura mínima requerida para procesar una orden.

    Reglas mínimas:
    - order_id presente
    - user_id presente
    - created_at presente
    - items como lista no vacía
    """
    if not order.get("order_id"):
        return False
    if not order.get("user_id"):
        return False
    if not order.get("created_at"):
        return False
    if not isinstance(order.get("items"), list) or len(order.get("items", [])) == 0:
        return False
    return True


def orders_to_dataframe(orders_json):
    """
    Convierte JSON de órdenes a un DataFrame a nivel item.

    Reglas aplicadas:
    - Descarta órdenes que no cumplen estructura mínima.
    - Para cada orden válida, aplana cada item en una fila.
    - Descarta items sin sku, qty o price.
    - Si metadata no existe, usa diccionario vacío.

    Args:
        orders_json: Lista de órdenes en formato dict.

    Returns:
        pandas.DataFrame: Dataset normalizado a nivel item.
    """
    flattened_rows = []
    invalid_orders = 0
    invalid_items = 0

    for order in orders_json:
        if not _is_valid_order(order):
            invalid_orders += 1
            continue

        metadata = order.get("metadata") or {}

        for item in order.get("items", []):
            sku = item.get("sku")
            qty = item.get("qty")
            price = item.get("price")

            if sku is None or qty is None or price is None:
                invalid_items += 1
                continue

            flattened_rows.append(
                {
                    "order_id": order.get("order_id"),
                    "user_id": order.get("user_id"),
                    "amount": order.get("amount"),
                    "currency": order.get("currency"),
                    "created_at": order.get("created_at"),
                    "source": metadata.get("source"),
                    "promo": metadata.get("promo"),
                    "sku": sku,
                    "qty": qty,
                    "price": price,
                }
            )

    df = pd.DataFrame(flattened_rows)
    logging.info(
        "Transform summary - valid rows: %s | invalid orders: %s | invalid items: %s",
        len(df),
        invalid_orders,
        invalid_items,
    )
    return df


def remove_duplicates(df):
    """Elimina duplicados por clave de negocio (`order_id`, `sku`).

    Mantiene la última ocurrencia para facilitar reconciliación de eventos.
    """
    if df.empty:
        return df
    return df.drop_duplicates(subset=["order_id", "sku"], keep="last")


def add_partition_column(df):
    """Agrega columna de partición por fecha (`YYYY-MM-DD`).

    Convierte `created_at` a datetime UTC, descarta nulos resultantes y
    deriva `date` como string para uso en rutas de partición.
    """
    if df.empty:
        df["date"] = pd.Series(dtype="string")
        return df

    result = df.copy()
    result["created_at"] = pd.to_datetime(result["created_at"], utc=True, errors="coerce")
    result = result[result["created_at"].notna()]
    result["date"] = result["created_at"].dt.strftime("%Y-%m-%d")
    return result