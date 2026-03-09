# PSet 2 – NYC Taxi Data Pipeline
**Pablo Jarrín — 00331629**

Pipeline de datos end-to-end orquestado con **Mage + dbt + PostgreSQL** sobre Docker, que ingesta ~164 millones de registros de viajes de taxi de NYC (Yellow y Green, 2022-2025), los limpia, transforma y modela en un esquema dimensional particionado (Gold) para análisis de negocio.

---

## Tabla de Contenidos

1. [Arquitectura Medallion](#1-arquitectura-medallion)
2. [Infraestructura Docker](#2-infraestructura-docker)
3. [Esquema de Datos](#3-esquema-de-datos)
4. [Pipelines de Mage — Detalle Paso a Paso](#4-pipelines-de-mage--detalle-paso-a-paso)
5. [Triggers y Orquestación](#5-triggers-y-orquestación)
6. [Gestión de Secretos](#6-gestión-de-secretos)
7. [Particionamiento](#7-particionamiento)
8. [dbt — Modelos y Tests](#8-dbt--modelos-y-tests)
9. [Notebook de Análisis (20 Preguntas)](#9-notebook-de-análisis-20-preguntas)
10. [Cobertura de Datos](#10-cobertura-de-datos)
11. [Cómo Ejecutar](#11-cómo-ejecutar)
12. [Evidencias](#12-evidencias)

---

## 1. Arquitectura Medallion

El proyecto sigue la arquitectura de medallas (Bronze → Silver → Gold):

```
NYC TLC (Parquet/CSV)
        │
        ▼
┌──────────────────┐
│   BRONZE (Raw)   │  Schema: bronze
│  trips_raw       │  Tabla única con todos los viajes (yellow + green)
│  taxi_zone_lookup│  CSV de zonas descargado de NYC TLC
└────────┬─────────┘
         │  dbt run --select silver
         ▼
┌──────────────────┐
│ SILVER (Curated) │  Schema: public_silver
│  trips_clean     │  Vista: limpieza, cast de tipos, cálculo de duración,
│                  │  filtros de calidad, enriquecimiento con zonas
└────────┬─────────┘
         │  dbt run --select gold
         ▼
┌──────────────────┐
│  GOLD (Marts)    │  Schema: public_gold
│  fct_trips       │  Fact table (RANGE partition by pickup_date, mensual)
│  dim_zone        │  Dimension (HASH partition, 4 buckets)
│  dim_service_type│  Dimension (LIST partition: yellow, green)
│  dim_payment_type│  Dimension (LIST partition: cash, card, other)
│  dim_date        │  Dimension (tabla estándar)
│  dim_vendor      │  Dimension (tabla estándar)
└──────────────────┘
```

**Volumen total en Gold:** ~164 millones de registros en `fct_trips` abarcando datos de Enero 2022 a Marzo 2025.

---

## 2. Infraestructura Docker

El proyecto corre en 4 contenedores definidos en `docker-compose.yml`:

| Servicio | Imagen | Puerto | Función |
|----------|--------|--------|---------|
| **postgres** | `postgres:13` | 5432 | Base de datos principal (schemas: bronze, public_silver, public_gold) |
| **pgadmin** | `dpage/pgadmin4` | 8085 | Administrador visual de PostgreSQL |
| **mage** | `mageai/mageai` | 6789 | Orquestador de pipelines + dbt |
| **sparknotebook** | Python 3.11 + Jupyter | 8888 | Notebook de análisis |

### Variables de entorno (`.env`)

Las credenciales se leen desde `.env` (no incluido en git). Ver `.env.example` para el formato:

```
POSTGRES_USER=postgres
POSTGRES_PASSWORD=change_me
POSTGRES_DB=warehouse
POSTGRES_HOST=postgres
POSTGRES_PORT=5432
```

---

## 3. Esquema de Datos

### Bronze (`bronze`)

**`bronze.trips_raw`** — Tabla acumulativa con todos los viajes crudos:
- Columnas originales del parquet (VendorID, tpep_pickup_datetime, trip_distance, fare_amount, etc.)
- Columnas agregadas por el pipeline: `ingest_ts` (timestamp de ingesta), `source_month` (ej: "2024-01"), `service_type` ("yellow" o "green")
- La tabla se crea dinámicamente según el schema del primer batch. Si un parquet tiene columnas nuevas, se agregan con `ALTER TABLE ADD COLUMN`.

**`bronze.taxi_zone_lookup`** — 265 zonas de NYC (LocationID, Borough, Zone, service_zone)

### Silver (`public_silver`)

**`public_silver.trips_clean`** — Vista materializada que:
1. Unifica `tpep_pickup_datetime` (yellow) y `lpep_pickup_datetime` (green) en `pickup_ts`
2. Castea todos los campos numéricos a tipos consistentes
3. Calcula `trip_duration_min = extract(epoch from (dropoff_ts - pickup_ts)) / 60`
4. Genera `trip_key` como MD5 hash de campos clave para deduplicación
5. Filtra viajes inválidos: pickup_ts NULL, dropoff_ts NULL, pickup > dropoff, distancia < 0, total < 0
6. Enriquece con borough/zone via JOIN a `bronze.taxi_zone_lookup`
7. Marca `is_pickup_date_out_of_expected_range` para fechas fuera de 2022-2025
8. Filtra filas sin match en zona (pu_location_lookup_id IS NOT NULL AND do_location_lookup_id IS NOT NULL)

### Gold (`public_gold`)

| Tabla | Tipo | Columnas clave | Materialización |
|-------|------|---------------|-----------------|
| `fct_trips` | Fact | trip_key, pickup_date_key, pu_zone_key, do_zone_key, service_type_key, payment_type_key, vendor_key, pickup_ts, dropoff_ts, pickup_date, trip_duration_min, passenger_count, trip_distance, fare_amount, tip_amount, total_amount, source_month | Incremental (delete+insert) |
| `dim_zone` | Dimension | zone_key (LocationID), borough, zone, service_zone | Incremental (delete+insert) |
| `dim_service_type` | Dimension | service_type_key, service_type | Incremental (delete+insert) |
| `dim_payment_type` | Dimension | payment_type_key, payment_type (cash/card/other) | Incremental (delete+insert) |
| `dim_date` | Dimension | date_key (YYYYMMDD), full_date, year, month, day, day_of_week | Table |
| `dim_vendor` | Dimension | vendor_key, vendor_id | Table |

---

## 4. Pipelines de Mage — Detalle Paso a Paso

### Pipeline 1: `ingest_bronze_backfill`

**Propósito:** Carga histórica masiva de datos desde NYC TLC (Enero 2022 – Diciembre 2025).

**Diagrama de bloques:**
```
load_runtime_params_backfill (data_loader)
        │
        ├──→ ingest_yellow_backfill (transformer)
        ├──→ ingest_green_backfill (transformer)
        └──→ ingest_zones_backfill (transformer)
                    │
                    └──→ trigger_silver_backfillr (custom)
```

**Paso a paso:**

1. **`load_runtime_params_backfill`** — Lee 4 runtime variables opcionales (`year_start`, `year_end`, `month_start`, `month_end`) y genera un DataFrame con los meses a procesar. Sin variables: genera los 48 meses de 2022-2025. Con variables (ej: `year_start=2024, year_end=2024, month_start=3, month_end=3`): genera solo ese mes.

2. **`ingest_yellow_backfill`** — Por cada fila del DataFrame:
   - Descarga el parquet de `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_{YYYY-MM}.parquet`
   - Lo lee en batches de 50,000 filas con `pyarrow.ParquetFile.iter_batches()`
   - Normaliza columnas enteras (VendorID, PULocationID, etc.) a `Int64`
   - Agrega columnas `ingest_ts`, `source_month`, `service_type='yellow'`
   - Borra filas existentes para ese `(source_month, service_type)` → idempotencia
   - Carga con `COPY FROM STDIN WITH CSV HEADER` (más rápido que INSERT)
   - Si el mes no existe en NYC TLC (404/403), lo skipea

3. **`ingest_green_backfill`** — Idéntico pero con `service_type='green'`

4. **`ingest_zones_backfill`** — Descarga `taxi_zone_lookup.csv`, hace `TRUNCATE bronze.taxi_zone_lookup` (sin DROP para no romper la vista silver que depende de esta tabla), luego `INSERT` con `to_sql(if_exists='append')`

5. **`trigger_silver_backfillr`** — Usa `trigger_pipeline('dbt_build_silver')` para encadenar el siguiente pipeline

### Pipeline 2: `ingest_bronze` (Monthly)

**Propósito:** Ingesta incremental de un solo mes (usado por triggers mensuales).

**Diagrama:**
```
load_runtime_params (data_loader)
        │
        ├──→ ingest_yellow (transformer)
        ├──→ ingest_green (transformer)
        └──→ ingest_zones (transformer)
                    │
                    └──→ callback_silver (custom)
```

Idéntico al backfill pero procesa UN solo mes basado en `execution_date` del trigger.

### Pipeline 3: `dbt_build_silver`

**Propósito:** Ejecuta `dbt run --select silver` para crear/actualizar la vista `public_silver.trips_clean`.

**Diagrama:**
```
silver (dbt block: "dbt run --select silver")
        │
        └──→ trigger_gold (custom: trigger_pipeline('dbt_build_gold'))
```

### Pipeline 4: `dbt_build_gold`

**Propósito:** Crea tablas particionadas (si no existen) y ejecuta `dbt run --select gold` para poblar el esquema dimensional.

**Diagrama:**
```
create_gold_partitions (SQL data_loader)
        │
        └──→ gold (dbt block: "dbt run --select gold")
                │
                └──→ trigger_qualitychecks (custom: trigger_pipeline('quality_checks'))
```

1. **`create_gold_partitions`** — SQL que crea las tablas particionadas en `public_gold` (DROP CASCADE + CREATE TABLE ... PARTITION BY). Solo necesita ejecutarse una vez; dbt luego hace INSERT incremental.

2. **`gold`** — Ejecuta `dbt run --select gold`. Los 6 modelos gold se materializan:
   - `fct_trips`: incremental (delete+insert por trip_key)
   - `dim_zone`, `dim_service_type`, `dim_payment_type`: incremental
   - `dim_date`, `dim_vendor`: table (recreadas completas)

### Pipeline 5: `quality_checks`

**Propósito:** Ejecuta `dbt test --select gold` para validar la calidad de los datos.

**Diagrama:**
```
quality_checks (dbt block: "dbt test --select gold")
```

Tests definidos en `schema.yml`:
- `fct_trips.trip_key`: unique, not_null
- `fct_trips.pu_zone_key → dim_zone.zone_key`: relationship
- `fct_trips.do_zone_key → dim_zone.zone_key`: relationship
- `fct_trips.pickup_date_key → dim_date.date_key`: relationship
- `dim_zone.zone_key`: unique, not_null
- `dim_date.date_key`: unique, not_null
- `dim_service_type.service_type`: accepted_values ['yellow', 'green']
- `dim_payment_type.payment_type`: accepted_values ['cash', 'card', 'other']

---

## 5. Triggers y Orquestación

La orquestación usa **custom blocks con `trigger_pipeline()`** para encadenar pipelines en secuencia:

```
ingest_bronze_backfill
    └──→ callback: trigger_pipeline('dbt_build_silver')
              └──→ callback: trigger_pipeline('dbt_build_gold')
                        └──→ callback: trigger_pipeline('quality_checks')
```

### Triggers configurados en Mage UI:

| Trigger | Pipeline | Tipo | Frecuencia |
|---------|----------|------|------------|
| backfill_trigger | `ingest_bronze_backfill` | Schedule | Manual / On-demand |

**Runtime Variables del trigger:**

| Variable | Tipo | Default | Ejemplo |
|----------|------|---------|---------|
| `year_start` | int | 2022 | 2024 |
| `year_end` | int | 2025 | 2024 |
| `month_start` | int | 1 | 3 |
| `month_end` | int | 12 | 3 |

**Evidencia de triggers:**

| Trigger | Screenshot |
|---------|-----------|
| Backfill Bronze | ![Trigger Bronze](Evidencia/backfilltriggerbronze.png) |
| Silver | ![Trigger Silver](Evidencia/triggersilver.png) |
| Gold | ![Trigger Gold](Evidencia/triggergold.png) |
| Quality Checks | ![Trigger QC](Evidencia/triggerqualitychecks.png) |

---

## 6. Gestión de Secretos

**Nivel Docker:** Las variables de entorno se leen desde `.env` y se inyectan a los contenedores via `docker-compose.yml`:
```yaml
environment:
  POSTGRES_USER: ${POSTGRES_USER}
  POSTGRES_PASSWORD: ${POSTGRES_PASSWORD}
  POSTGRES_DB: ${POSTGRES_DB}
  POSTGRES_HOST: ${POSTGRES_HOST}
```

**Nivel Mage (Transformers):** Los bloques Python usan `get_secret_value()` de Mage Secrets:
```python
from mage_ai.data_preparation.shared.secrets import get_secret_value
user = get_secret_value('POSTGRES_USER')
password = get_secret_value('POSTGRES_PASSWORD')
host = get_secret_value('POSTGRES_HOST')
db = get_secret_value('POSTGRES_DB')
```

**Nivel dbt (profiles.yml):** Usa `env_var()` de dbt/Jinja:
```yaml
host: "{{ env_var('POSTGRES_HOST') }}"
user: "{{ env_var('POSTGRES_USER') }}"
password: "{{ env_var('POSTGRES_PASSWORD') }}"
```

**Nivel Mage IO Config:** Usa `mage_secret_var()`:
```yaml
POSTGRES_DBNAME: "{{ mage_secret_var('POSTGRES_DB') }}"
POSTGRES_USER: "{{ mage_secret_var('POSTGRES_USER') }}"
```

**Evidencia de Secrets configurados en Mage UI:**

![Mage Secrets](Evidencia/secrets.png)

---

## 7. Particionamiento

### Estrategia por tabla

| Tabla | Tipo Partición | Clave | Particiones | Razón |
|-------|---------------|-------|-------------|-------|
| `fct_trips` | RANGE | `pickup_date` | 49 (12/año × 4 años + default) | Las consultas filtran por fecha; partition pruning elimina particiones no relevantes |
| `dim_zone` | HASH | `zone_key` | 4 buckets | Distribuye 265 zonas uniformemente, optimiza JOINs paralelos |
| `dim_service_type` | LIST | `service_type` | 2 (yellow, green) | Solo 2 valores posibles; acceso directo a la partición correcta |
| `dim_payment_type` | LIST | `payment_type` | 3 (cash, card, other) | Solo 3 valores; acceso directo |

### DDL de particiones (ejecutado por `create_gold_partitions.sql`):

```sql
-- fct_trips: 48 particiones mensuales + default
CREATE TABLE public_gold.fct_trips (
    trip_key VARCHAR(64) NOT NULL,
    pickup_date DATE NOT NULL,
    ...
    PRIMARY KEY (trip_key, pickup_date)
) PARTITION BY RANGE (pickup_date);

CREATE TABLE public_gold.fct_trips_2022_01 PARTITION OF public_gold.fct_trips
    FOR VALUES FROM ('2022-01-01') TO ('2022-02-01');
-- ... (48 particiones mensuales de 2022-01 a 2025-12)
CREATE TABLE public_gold.fct_trips_default PARTITION OF public_gold.fct_trips DEFAULT;

-- dim_zone: HASH con 4 buckets
CREATE TABLE public_gold.dim_zone (zone_key BIGINT NOT NULL, ...) PARTITION BY HASH (zone_key);
CREATE TABLE public_gold.dim_zone_p0 PARTITION OF public_gold.dim_zone FOR VALUES WITH (MODULUS 4, REMAINDER 0);
-- ... p1, p2, p3

-- dim_service_type: LIST
CREATE TABLE public_gold.dim_service_type (...) PARTITION BY LIST (service_type);
CREATE TABLE public_gold.dim_service_type_yellow ... FOR VALUES IN ('yellow');
CREATE TABLE public_gold.dim_service_type_green  ... FOR VALUES IN ('green');

-- dim_payment_type: LIST
CREATE TABLE public_gold.dim_payment_type (...) PARTITION BY LIST (payment_type);
CREATE TABLE public_gold.dim_payment_type_cash  ... FOR VALUES IN ('cash');
CREATE TABLE public_gold.dim_payment_type_card  ... FOR VALUES IN ('card');
CREATE TABLE public_gold.dim_payment_type_other ... FOR VALUES IN ('other');
```

### Verificación de partition pruning

```sql
-- Solo escanea fct_trips_2024_01 (1 de 49 particiones)
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM public_gold.fct_trips
WHERE pickup_date BETWEEN '2024-01-01' AND '2024-01-31';

-- Solo escanea 1 de 4 hash buckets
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM public_gold.dim_zone WHERE zone_key = 100;
```

---

## 8. dbt — Modelos y Tests

### Proyecto: `taxi_pipeline`

**Configuración** (`dbt_project.yml`):
```yaml
models:
  taxi_pipeline:
    silver:
      +materialized: view
      +schema: silver
    gold:
      +materialized: table
      +schema: gold
```

**Profile** (`profiles.yml`): Conecta a PostgreSQL via variables de entorno, schema base `public`. dbt prefija con `public_` → schemas resultantes: `public_silver`, `public_gold`.

### Modelos Silver

| Modelo | Tipo | Descripción |
|--------|------|-------------|
| `trips_clean` | VIEW | Limpieza integral de trips_raw + enriquecimiento con zonas |

### Modelos Gold

| Modelo | Tipo | unique_key | Estrategia incremental |
|--------|------|-----------|----------------------|
| `fct_trips` | Incremental | `trip_key` | delete+insert |
| `dim_zone` | Incremental | `zone_key` | delete+insert |
| `dim_service_type` | Incremental | `service_type_key` | delete+insert |
| `dim_payment_type` | Incremental | `payment_type_key` | delete+insert |
| `dim_date` | Table | — | Full refresh |
| `dim_vendor` | Table | — | Full refresh |

### Tests de calidad (`schema.yml`)

| Test | Modelo | Columna | Tipo |
|------|--------|---------|------|
| unique | fct_trips | trip_key | Integridad |
| not_null | fct_trips | trip_key | Completitud |
| relationships | fct_trips | pu_zone_key → dim_zone.zone_key | Integridad referencial |
| relationships | fct_trips | do_zone_key → dim_zone.zone_key | Integridad referencial |
| relationships | fct_trips | pickup_date_key → dim_date.date_key | Integridad referencial |
| unique | dim_zone | zone_key | Integridad |
| not_null | dim_zone | zone_key | Completitud |
| unique | dim_date | date_key | Integridad |
| not_null | dim_date | date_key | Completitud |
| accepted_values | dim_service_type | service_type: [yellow, green] | Validez |
| accepted_values | dim_payment_type | payment_type: [cash, card, other] | Validez |

---

## 9. Notebook de Análisis (20 Preguntas)

El notebook `notebooks/data_analysis.ipynb` responde 20 preguntas de negocio consultando exclusivamente la capa Gold (`public_gold`):

| # | Pregunta | Tablas Gold consultadas |
|---|----------|----------------------|
| 1 | Viajes por mes (2024) | fct_trips |
| 2 | Viajes por service_type y mes | fct_trips, dim_service_type |
| 3 | Top 10 zonas de pickup (2024) | fct_trips, dim_zone |
| 4 | Top 10 zonas de dropoff (2024) | fct_trips, dim_zone |
| 5 | Top 5 boroughs por mes (pickup) | fct_trips, dim_zone |
| 6 | Horas pico por día de semana | fct_trips |
| 7 | Distribución de viajes por día de semana | fct_trips |
| 8 | Ingreso total por mes | fct_trips |
| 9 | Ingreso total por service_type y mes | fct_trips, dim_service_type |
| 10 | Tip % promedio por mes | fct_trips |
| 11 | Tip % por borough y mes | fct_trips, dim_zone |
| 12 | Top 10 zonas por ingreso total | fct_trips, dim_zone |
| 13 | Top 10 zonas por tip % (min 100 viajes) | fct_trips, dim_zone |
| 14 | Comparación cash vs card | fct_trips, dim_payment_type |
| 15 | Duración promedio por mes | fct_trips |
| 16 | Distancia promedio por mes | fct_trips |
| 17 | Velocidad promedio por borough y hora | fct_trips, dim_zone |
| 18 | Percentiles p50/p90 de duración por borough | fct_trips, dim_zone |
| 19 | Top 10 zonas por p90 de duración | fct_trips, dim_zone |
| 20 | Top 10 rutas borough→borough | fct_trips, dim_zone |

---

## 10. Cobertura de Datos

### Datos ingestados en Bronze

| Período | Yellow | Green | Zonas |
|---------|--------|-------|-------|
| 2022-01 a 2022-12 | ✅ | ✅ | ✅ |
| 2023-01 a 2023-12 | ✅ | ✅ | ✅ |
| 2024-01 a 2024-12 | ✅ | ✅ | ✅ |
| 2025-01 a 2025-11 | ✅ | ✅ | ✅ |

### Volumen aproximado en Gold

| Tabla | Registros aprox. |
|-------|-----------------|
| `fct_trips` | ~164,000,000 |
| `dim_zone` | 265 |
| `dim_service_type` | 2 |
| `dim_payment_type` | 3 |
| `dim_date` | ~1,400 |
| `dim_vendor` | ~4 |

---

## 11. Cómo Ejecutar

### Requisitos previos
- Docker Desktop con al menos 4 GB de RAM
- Git

### Pasos

```bash
# 1. Clonar
git clone https://github.com/pablojarring/pset2_Pablo_Jarrin_00331629.git
cd pset2_Pablo_Jarrin_00331629

# 2. Crear .env (copiar de ejemplo y ajustar)
cp .env.example .env

# 3. Levantar servicios
docker compose up -d

# 4. Acceder a Mage
# http://localhost:6789

# 5. Configurar Mage Secrets (en UI: Settings → Secrets)
#    POSTGRES_USER=postgres
#    POSTGRES_PASSWORD=postgres123
#    POSTGRES_HOST=postgres
#    POSTGRES_DB=warehouse

# 6. Ejecutar pipeline ingest_bronze_backfill
#    (con runtime vars: year_start=2022, year_end=2025, month_start=1, month_end=12)
#    El pipeline encadena automáticamente: bronze → silver → gold → quality_checks

# 7. Verificar en PgAdmin (http://localhost:8085)
#    SELECT count(*) FROM public_gold.fct_trips;

# 8. Abrir notebook (http://localhost:8888)
#    Ejecutar notebooks/data_analysis.ipynb
```

---

## 12. Evidencias

### Triggers configurados en Mage

| Trigger | Pipeline | Evidencia |
|---------|----------|-----------|
| Backfill Bronze | ingest_bronze_backfill | ![](Evidencia/backfilltriggerbronze.png) |
| Silver | dbt_build_silver | ![](Evidencia/triggersilver.png) |
| Gold | dbt_build_gold | ![](Evidencia/triggergold.png) |
| Quality Checks | quality_checks | ![](Evidencia/triggerqualitychecks.png) |

### Secrets configurados

![Mage Secrets](Evidencia/secrets.png)

### Comandos de verificación de particionamiento

```sql
-- Ver estructura de particiones de fct_trips
\d+ public_gold.fct_trips

-- Ver particiones de dim_zone
\d+ public_gold.dim_zone

-- Contar registros totales en gold
SELECT count(*) FROM public_gold.fct_trips;

-- Partition pruning: solo escanea 1 partición mensual
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM public_gold.fct_trips
WHERE pickup_date BETWEEN '2024-01-01' AND '2024-01-31';
```
