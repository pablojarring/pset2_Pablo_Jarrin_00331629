# NYC Taxi Data Pipeline (PSet 02)

Data Pipeline orquestado con Mage + PostgreSQL + dbt para ingestar, transformar y modelar datos de viajes de taxi de NYC (Yellow y Green).

## 1. Arquitectura (Medallion)

El pipeline sigue la arquitectura de medallas:
*   **Bronze (Raw)**: Datos crudos ingestados desde la web oficial de NYC TLC. Se almacenan en PostgreSQL con metadatos de ingesta (`ingest_ts`).
*   **Silver (Curated)**: Vistas en dbt que limpian y estandarizan los datos (filtros de fechas, distancias válidas, formateo de tipos).
*   **Gold (Marts)**: Modelo dimensional en esquema estrella, materializado como tablas particionadas para optimizar consultas de análisis.
    *   **Hechos**: `fct_trips` (Partition by RANGE date)
    *   **Dimensiones**: `dim_zone`, `dim_service_type`, `dim_payment_type` (Partition by HASH/LIST)

## 2. Tabla de Cobertura

Estado de la ingesta de datos mensuales:

| Year-Month | Service Type | Status | Row Count |
|------------|--------------|--------|-----------|
| 2024-01    | Yellow       | Loaded | ...       |
| 2024-01    | Green        | Loaded | ...       |
| ...        | ...          | ...    | ...       |

_(Llenar con datos reales tras ejecución)_

## 3. Despliegue

```bash
docker compose up -d
```
Acceder a Mage: http://localhost:6789

## 4. Pipelines de Mage

| Pipeline Name | Descripción |
|---------------|-------------|
| `ingest_bronze` | Ingesta datos crudos a capa Bronze (idempotente). |
| `dbt_build_silver` | Ejecuta `dbt run` para capa Silver (vistas). |
| `dbt_build_gold` | Crea particiones y ejecuta `dbt run` incremental para capa Gold. |
| `quality_checks` | Ejecuta `dbt test` para validar calidad de datos. |

## 5. Triggers

*   **`ingest_monthly`**: Schedule trigger (mensual) para ingestar nuevos datos.
*   **`dbt_after_ingest`**: Event trigger que dispara `dbt_build_silver` -> `dbt_build_gold` -> `quality_checks` tras una ingesta exitosa.

## 6. Gestión de Secretos

Los secretos se gestionan en Mage Secrets (no en código):
*   `POSTGRES_USER`
*   `POSTGRES_PASSWORD`
*   `POSTGRES_HOST`
*   `POSTGRES_DBNAME`

## 7. Particionamiento (Evidencias)

### Comandos para verificar:
Ejecutar en terminal de Postgres (`docker exec -it <db_container> psql -U postgres ...`):

**Hechos (RANGE):**
```sql
\d+ public_gold.fct_trips
```
_Debe mostrar: Partition key: RANGE (pickup_date)_

**Dimensiones (HASH/LIST):**
```sql
\d+ public_gold.dim_zone
\d+ public_gold.dim_service_type
```

### Partition Pruning (EXPLAIN ANALYZE)

**Consulta 1: Filtro por mes (Debe escanear solo 1 partición)**
```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT count(*) FROM public_gold.fct_trips WHERE pickup_date BETWEEN '2024-01-01' AND '2024-01-31';
```

**Consulta 2: Búsqueda por Hash Key**
```sql
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM public_gold.dim_zone WHERE zone_key = 100;
```

## 8. dbt

Modelos materializados como `incremental` en Gold para preservar particiones.
Tests configurados en `schema.yml`:
*   Effective tests: `unique`, `not_null`, `relationships`

## 9. Troubleshooting

1.  **Error de memoria en Docker**: Aumentar RAM a 4GB en configuraciones de Docker Desktop.
2.  **dbt no encuentra profile**: Verificar `profiles.yml` y variables de entorno en `io_config.yaml`.
3.  **Conflictos de partición**: Si se cambia el esquema de particionado, hacer `DROP CASCADE` manual de las tablas gold.
