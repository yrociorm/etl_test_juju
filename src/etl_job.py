"""Job principal ETL ejecutable por CLI.

Flujo general:
1) Extract: lectura de órdenes desde fuente mock JSON.
2) Raw: persistencia del payload original.
3) Transform: incrementalidad, validación/normalización, dedupe, partición.
4) Load: escritura en Parquet particionado por fecha (curated).

Incluye estrategia de idempotencia mediante overwrite de particiones afectadas.
"""

import argparse
import json
import logging
import shutil
from pathlib import Path

from src.api_client import load_orders_from_json
from src.transforms import (
    add_partition_column,
    filter_orders_since,
    orders_to_dataframe,
    remove_duplicates,
)


logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

RAW_PATH = Path("output/raw")
CURATED_PATH = Path("output/curated")


def _ensure_output_dirs():
    """Crea directorios de salida raw/curated si no existen."""
    RAW_PATH.mkdir(parents=True, exist_ok=True)
    CURATED_PATH.mkdir(parents=True, exist_ok=True)


def _save_raw_payload(orders):
    """Guarda el payload original de órdenes en la capa raw."""
    raw_file = RAW_PATH / "orders_raw.json"
    with open(raw_file, "w", encoding="utf-8") as f:
        json.dump(orders, f, ensure_ascii=False, indent=2)
    logging.info("Saved raw payload to %s", raw_file)


def _write_curated_partitions(df):
    """Escribe capa curated en Parquet por partición de fecha.

    Para asegurar idempotencia, elimina y recrea únicamente las particiones
    impactadas por la corrida actual.
    """
    if df.empty:
        logging.info("No curated rows to write")
        return

    affected_dates = sorted(df["date"].unique())

    # Idempotencia: recalcular y sobrescribir únicamente las particiones afectadas.
    for date in affected_dates:
        partition_path = CURATED_PATH / f"date={date}"
        if partition_path.exists():
            shutil.rmtree(partition_path)
        partition_path.mkdir(parents=True, exist_ok=True)

        group = df[df["date"] == date]
        file_path = partition_path / "orders.parquet"
        group.to_parquet(file_path, index=False)
        logging.info("Wrote curated partition %s (%s rows)", partition_path, len(group))


def run_etl(input_path: str, since: str | None = None, retries: int = 3, retry_delay: int = 1):
    """Ejecuta el pipeline ETL completo.

    Args:
        input_path: Ruta al JSON local con órdenes.
        since: Umbral incremental ISO8601 UTC (opcional).
        retries: Reintentos de lectura de la fuente.
        retry_delay: Espera entre reintentos (segundos).
    """
    logging.info("Starting ETL job")
    _ensure_output_dirs()

    # Extract
    orders = load_orders_from_json(input_path, retries=retries, retry_delay=retry_delay)
    logging.info("Extracted orders: %s", len(orders))

    # Raw
    _save_raw_payload(orders)

    # Transform
    incremental_orders = filter_orders_since(orders, since=since)
    logging.info("Orders after incremental filter: %s", len(incremental_orders))

    df = orders_to_dataframe(incremental_orders)
    df = remove_duplicates(df)
    df = add_partition_column(df)

    # Load (curated)
    _write_curated_partitions(df)
    logging.info("ETL completed")


def parse_args():
    """Construye y parsea argumentos de línea de comandos."""
    parser = argparse.ArgumentParser(description="Local ETL job for mock API orders")
    parser.add_argument("--input-path", default="sample_data/api_orders.json", help="Ruta al JSON de órdenes")
    parser.add_argument(
        "--since",
        default=None,
        help="Filtro incremental ISO8601 UTC. Ej: 2025-08-21T00:00:00Z",
    )
    parser.add_argument("--retries", type=int, default=3, help="Número de reintentos de lectura")
    parser.add_argument("--retry-delay", type=int, default=1, help="Espera (segundos) entre reintentos")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    run_etl(
        input_path=args.input_path,
        since=args.since,
        retries=args.retries,
        retry_delay=args.retry_delay,
    )