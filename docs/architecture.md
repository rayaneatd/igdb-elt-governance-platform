# Architecture

## Scope

The repository contains a local ELT pipeline and a Flask dashboard. The dashboard reads the PostgreSQL analytics and operational tables; it is started separately from the ELT pipeline. The current local stack uses PostgreSQL and Azurite through Docker Compose, publishing their ports only on loopback. Separate pipeline and web container images are defined, and GitHub Actions builds and publishes them to GHCR. Azure deployment has not been completed or verified.

## Runtime flow

`main.py` is the pipeline entry point. It initializes the storage client and PostgreSQL pool, applies the operational SQL schema, marks stale `RUNNING` runs as failed, and starts the two pipeline layers concurrently:

```text
                         +--> RAW worker: IGDB API -> JSON in storage
main.py / run_full_pipeline
                         +--> ANALYTICS worker: successful RAW logs -> JSON -> Polars -> PostgreSQL

app/server.py -> Flask UI and API -> PostgreSQL
```

The ANALYTICS worker polls while RAW is running and exits after RAW signals completion and no more eligible batches are found. These workers communicate through raw files and PostgreSQL batch logs, not through an in-memory queue.

### RAW layer

For each registered model, the RAW worker builds an IGDB Apicalypse query, requests a page, checks that records contain `id` and `updated_at`, writes non-empty responses to the `data` storage container, then records the page attempt in `logs.batch_logs`. A storage or extraction failure is raised and the run is marked failed.

### ANALYTICS layer

The ANALYTICS worker selects successful RAW batch log entries, downloads their corresponding JSON files, concatenates pages into a Polars DataFrame, aligns fields to the registered model, deduplicates IDs, runs the current primary-key check, and writes to PostgreSQL. Regular entities use primary-key upserts; games use an SCD2 table. The layer advances its own batch checkpoint only after loading a batch.

### Dashboard

`app/server.py` serves the dashboard and JSON API. Its backend modules separate authentication, analytical queries, and operational/governance queries. It reads the same PostgreSQL instance but does not launch or schedule the ELT pipeline.

The analytics API serves KPIs, genre/platform distributions, a release timeline, top-rated games, and game search. Operational endpoints expose run, batch, checkpoint, replay, schema-history, and recent data-quality state. Authenticated users can read dashboard data; replay creation and checkpoint override endpoints require the `ADMIN` role. Heavy dashboard aggregations use an in-process cache with a three-minute TTL.

## Repository map

| Path | Responsibility |
| --- | --- |
| `main.py` | Initializes dependencies and runs RAW and ANALYTICS workers concurrently. |
| `src/igdb/client.py` | IGDB HTTP request, response parsing, and transient-error retry policy. |
| `src/igdb/auth.py` | Twitch client-credentials token retrieval. |
| `src/igdb/models/` | IGDB entity schemas, field declarations, endpoints, and model metadata. |
| `src/handle_ingestion.py` | RAW page extraction, persistence, batch logging, and RAW checkpoints. |
| `src/datalake/` | Blob/ADLS client selection and raw file reads/writes. |
| `src/database/analytics.py` | Schema alignment, deduplication, PostgreSQL writes, SCD2 handling, and ANALYTICS consumption. |
| `src/database/logs.py` | Run, batch, schema-history, and checkpoint persistence. |
| `src/database/fallback.py` | Replay-event state, ordering, and consumer locks. |
| `src/database/models/log_schemas.sql` | DDL for the operational `logs` schema. |
| `app/server.py` | Flask routes and application startup. |
| `app/backend/` | Authentication, dashboard queries, and operational queries used by Flask. |
| `tests/public/` | Unit and opt-in local PostgreSQL integration tests. |

## Registered entities

The model registry is exported from `src/igdb/models/__init__.py`.

| Model | IGDB endpoint | Current behavior |
| --- | --- | --- |
| `GameSchema` | `/games` | SCD2 history; list-valued relations are stored as arrays. |
| `CompanySchema` | `/companies` | Incremental, regular primary-key table. |
| `ReleaseDateSchema` | `/release_dates` | Incremental, regular primary-key table. |
| `GenreSchema` | `/genres` | Full-load model, regular primary-key table. |
| `PlatformSchema` | `/platforms` | Full-load model, regular primary-key table. |

Model fields define the source shape and the PostgreSQL columns. `BaseIGDBSchema.build_pg_query()` generates table DDL; `ensure_schema()` creates missing target tables and synchronizes declared indexes. This is not a general schema migration system: changes to existing table columns may require a manual migration.

## PostgreSQL responsibilities

- `public` contains entity tables and generated relationship tables.
- `logs.ingestion_runs` records RAW and ANALYTICS run state.
- `logs.batch_logs` records each RAW page attempt and is the source used by ANALYTICS to find stored pages.
- `logs.ingestion_checkpoints` stores separate per-table progress for each layer.
- `logs.fallback_events` stores targeted replay requests and statuses.
- `logs.schema_history` records model schema snapshots and detected differences; it does not automatically alter data tables.
- `logs.data_quality_results` stores per-rule outcomes for each ANALYTICS batch, including warnings and blocking failures.

The exact operational DDL is in `src/database/models/log_schemas.sql`.

## Local and hosted storage

In DEV, `src/datalake/service_client.py` creates an Azurite `BlobServiceClient`; in PROD, it selects an ADLS Gen2 `DataLakeServiceClient` using `DefaultAzureCredential`. The raw batch helpers write and read objects from the `data` container. The application does not create that container automatically.

The production client path is present in code, but an Azure-hosted deployment, identity configuration, and end-to-end ADLS validation are outside the verified scope of this project. The Dockerfiles select separate `pipeline` and `web` dependency groups; the web runtime does not import the Polars, Patito, or Azure SDK pipeline dependencies.
