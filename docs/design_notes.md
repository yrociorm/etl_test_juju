# Design notes (resumen)

## Stack y alcance

Se utilizó **Python + pandas** para mantener el pipeline simple, reproducible localmente y suficiente para el volumen de datos de la prueba. MSSQL se dejó fuera porque es opcional.

## Particionado y formato

- Capa `raw`: JSON original en `output/raw/orders_raw.json`.
- Capa `curated`: Parquet por fecha de evento en `output/curated/date=YYYY-MM-DD/orders.parquet`.

El particionado por fecha facilita cargas incrementales, pruning y organización compatible con una carga posterior por lotes.

## Claves y deduplicación

- Grano curated: 1 fila por `order_id` + `sku`.
- Clave de negocio para dedupe: (`order_id`, `sku`).

## Idempotencia e incrementalidad

- Incrementalidad con parámetro `--since` (filtro `created_at >= since`).
- Idempotencia por:
  1) deduplicación en transformación,
  2) overwrite de particiones afectadas (`date=...`) al escribir curated.

Esto evita duplicados en re-ejecuciones con la misma ventana de datos.

## Manejo de registros malformados

Se descartan órdenes sin campos obligatorios (`order_id`, `user_id`, `created_at`, `items`) y líneas de item sin `sku`, `qty` o `price`. Si falta `metadata`, se usa `{}`.

## Observabilidad (producción)

Mínimos recomendados:
- Logs por corrida: registros extraídos, filtrados incrementalmente, inválidos, escritos por partición.
- Métricas: `orders_extracted`, `orders_after_since`, `invalid_orders`, `invalid_items`, `rows_written`.
- Alertas: fallo de job, caída fuerte de volumen, zero rows inesperado.

## Carga a Redshift (enfoque)

1. Subir parquet particionado a bucket S3 (mismo layout `date=...`).
2. Cargar a staging con `COPY`.
3. Aplicar dedupe en SQL (window function + `ROW_NUMBER`).
4. Insertar a `fact_order` y mantener `dim_user` / `dim_product`.

DDL base incluido en `sql/redshift-ddl.sql`.
