"""Cliente de ingesta para la fuente mock de órdenes.

Este módulo abstrae la lectura del payload JSON local como si fuera
una llamada a una API externa, incorporando reintentos y validaciones
básicas de formato para mejorar la robustez del pipeline.
"""

import json
import logging
import time


def load_orders_from_json(file_path: str, retries: int = 3, retry_delay: int = 1):
    """
    Carga órdenes desde un archivo JSON local con política de reintentos.

    Args:
        file_path: Ruta al archivo JSON que contiene la lista de órdenes.
        retries: Número máximo de intentos de lectura/parseo.
        retry_delay: Segundos de espera entre intentos consecutivos.

    Returns:
        list[dict]: Lista de órdenes leídas desde el payload.

    Raises:
        Exception: Re-lanza la última excepción capturada al agotar reintentos.
        ValueError: Si el contenido no es una lista JSON de órdenes.
    """
    last_error = None

    for attempt in range(1, retries + 1):
        try:
            with open(file_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            if not isinstance(data, list):
                raise ValueError("El payload de órdenes debe ser una lista JSON")

            logging.info("Loaded %s orders from %s", len(data), file_path)
            return data

        except Exception as exc:
            last_error = exc
            logging.warning(
                "Error loading orders (attempt %s/%s): %s",
                attempt,
                retries,
                exc,
            )

            if attempt < retries:
                time.sleep(retry_delay)

    logging.error("Failed to load orders after %s retries", retries)
    raise last_error