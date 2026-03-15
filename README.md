# ETL Test — Prueba técnica Ingeniero de Datos

Pipeline ETL local (Python + pandas) que ingesta órdenes desde una API mock (JSON local), genera capa **raw** y **curated** particionada por fecha, con soporte incremental e idempotencia.

## Estructura

```text
etl-test/
├─ README.md
├─ requirements.txt
├─ sample_data/
│  ├─ api_orders.json
│  ├─ users.csv
│  └─ products.csv
├─ src/
│  ├─ api_client.py
│  ├─ transforms.py
│  ├─ etl_job.py
│  └─ db.py
├─ sql/
│  └─ redshift-ddl.sql
├─ tests/
│  └─ test_transforms.py
├─ output/
│  ├─ raw/
│  └─ curated/
└─ docs/design_notes.md
```

## Requisitos

- Python 3.10+

## Instalación

En Windows (cmd):

```bat
python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt
```

## Ejecutar ETL

Ejecución completa:

```bat
python -m src.etl_job --input-path sample_data/api_orders.json
```

Ejecución incremental:

```bat
python -m src.etl_job --input-path sample_data/api_orders.json --since 2025-08-21T00:00:00Z
```

Parámetros opcionales adicionales:

- `--retries` (default: `3`)
- `--retry-delay` (default: `1` segundo)

## Ejecutar tests

```bat
python -m pytest -q
```

## Salidas generadas

- Raw: `output/raw/orders_raw.json`
- Curated (Parquet por partición fecha):
  - `output/curated/date=YYYY-MM-DD/orders.parquet`

## Consumo en Power BI (Parquet particionado)

Para cargar el histórico completo en Power BI, conecta la **carpeta raíz** y no cada archivo manualmente.

Ruta recomendada:

- `c:\Users\yrmontoya\etl-test\output\curated`

### 1) Cargar carpeta

En Power BI Desktop:

1. **Obtener datos** → **Carpeta**
2. Selecciona `c:\Users\yrmontoya\etl-test\output\curated`
3. Clic en **Transformar datos**

### 2) Filtrar solo archivos parquet

En Power Query, filtra:

- `Extension = .parquet`

### 3) Crear columna personalizada `ParquetTable`

En la consulta de carpeta (por ejemplo `curated`):

1. **Agregar columna** → **Columna personalizada**
2. Nombre: `ParquetTable`
3. Fórmula:

```powerquery
Parquet.Document([Content])
```

Luego expande la columna `ParquetTable` para traer las columnas de negocio (ejemplo: `order_id`, `user_id`, `sku`, `qty`, `price`, `created_at`, etc.).

### 4) Crear columna de partición `partition_date`

En la misma consulta, crea otra columna personalizada:

1. **Agregar columna** → **Columna personalizada**
2. Nombre: `partition_date`
3. Fórmula (robusta para este proyecto):

```powerquery
try Date.FromText(Text.Start(Text.AfterDelimiter([Folder Path], "date="), 10)) otherwise null
```

Esta fórmula extrae la fecha desde rutas como `...\curated\date=2025-08-21\`.

### 5) Cerrar y aplicar

Cuando ya tengas columnas expandidas + `partition_date`, haz clic en **Cerrar y aplicar**.

## Visual sugerida: Top productos

### Medida DAX de ventas

En **Modelado** → **Nueva medida**:

```DAX
Ventas = SUMX('curated', 'curated'[qty] * 'curated'[price])
```

> Si tu tabla tiene otro nombre, reemplaza `'curated'` por el nombre real.

### Construcción de la visual

1. Inserta un **Gráfico de barras agrupadas**
2. Arrastra:
   - **Eje**: `sku`
   - **Valores**: `Ventas`
3. Ordena por `Ventas` en **descendente**
4. (Opcional) en Filtros aplica **Top N** = 10 para mostrar Top 10 productos.

### Recomendación

Como el dataset está a nivel item, para ranking de productos es más confiable usar `qty * price` (medida `Ventas`) que sumar directamente `amount`.

## Notas de implementación

- **Idempotencia:** deduplicación por (`order_id`, `sku`) + overwrite de particiones afectadas.
- **Incrementalidad:** filtro por `created_at >= --since`.
- **MSSQL:** no implementado (fuente opcional en el enunciado).
