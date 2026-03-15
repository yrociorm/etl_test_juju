-- DDL mínimo compatible con Redshift para modelo estrella.
--
-- Convenciones:
-- - dim_user y dim_product: dimensiones de referencia.
-- - fact_order: grano por línea de ítem (order_id + sku).
-- - sortkey por event_date para consultas por rango temporal.

CREATE TABLE IF NOT EXISTS dim_user (
    user_id VARCHAR(64) NOT NULL,
    email VARCHAR(255),
    created_at DATE,
    country VARCHAR(8),
    PRIMARY KEY (user_id)
)
DISTSTYLE AUTO
SORTKEY (user_id);


CREATE TABLE IF NOT EXISTS dim_product (
    sku VARCHAR(64) NOT NULL,
    name VARCHAR(255),
    category VARCHAR(100),
    price DECIMAL(12,2),
    PRIMARY KEY (sku)
)
DISTSTYLE AUTO
SORTKEY (sku);


CREATE TABLE IF NOT EXISTS fact_order (
    order_id VARCHAR(64) NOT NULL,
    user_id VARCHAR(64) NOT NULL,
    sku VARCHAR(64) NOT NULL,
    qty INT NOT NULL,
    price DECIMAL(12,2) NOT NULL,
    amount DECIMAL(12,2),
    currency VARCHAR(8),
    created_at TIMESTAMP NOT NULL,
    event_date DATE NOT NULL,
    source VARCHAR(32),
    promo VARCHAR(64)
)
DISTSTYLE AUTO
SORTKEY (event_date, order_id);

/*
 Query ejemplo 1: deduplicar por order_id + sku dejando el más reciente.
 (útil si se carga staging previo al fact definitivo)

 SELECT *
 FROM (
   SELECT
     *,
     ROW_NUMBER() OVER (PARTITION BY order_id, sku ORDER BY created_at DESC) AS rn
   FROM staging_orders
 ) x
 WHERE rn = 1;

 Query ejemplo 2: agregado diario de ventas.

 SELECT
   event_date,
   SUM(qty * price) AS gross_sales,
   COUNT(DISTINCT order_id) AS total_orders
 FROM fact_order
 GROUP BY event_date
 ORDER BY event_date;*/