# Development guide

## Prerequisites

- Windows PowerShell, Python 3.13+, `uv`, and Docker with Docker Compose.
- An IGDB application from the [Twitch Developer Console](https://dev.twitch.tv/console/apps).
- A local PostgreSQL 18.7 and Azurite instance; the repository's Compose file starts both.

## Configure and start locally

From the repository root:

```powershell
Copy-Item example.env .env
```

Set `TWITCH_CLIENT_ID` and `TWITCH_CLIENT_SECRET` in `.env`. The example config selects `ENVIRONMENT=DEV`, points PostgreSQL at `localhost:5432`, and uses the Azurite development connection string. It also contains development dashboard credentials and a development Flask key: replace them with local-only values you control. Do not expose this debug-mode app or use the sample credentials outside a private local environment.

Start the services and install the locked Python dependencies:

```powershell
docker compose up -d
uv sync
```

On a fresh Azurite volume, create the container expected by the code. The app writes to the `data` container but does not provision it:

```powershell
uv run python -c "from azure.storage.blob import BlobServiceClient; from src.config import dev_STORAGE_CONNECTION_STRING; c=BlobServiceClient.from_connection_string(dev_STORAGE_CONNECTION_STRING).get_container_client('data'); c.create_container() if not c.exists() else None"
```

Run the ELT pipeline:

```powershell
uv run python main.py
```

The pipeline applies `src/database/models/log_schemas.sql` on startup, then initializes RAW and ANALYTICS workers. It makes live requests to IGDB, so valid API credentials and network access are required.

In a second terminal, start the dashboard:

```powershell
uv run python app/server.py
```

Open `http://localhost:5000`. The app currently runs with Flask debug mode and uses environment-driven username/password authentication. Its defaults and development-only configuration are not production security controls. Azure hosting and public deployment are not verified.

## Tests

The regular suite uses `unittest` and does not require the live IGDB API:

```powershell
uv run python -m unittest discover -s tests/public -v
```

The opt-in PostgreSQL tests require `ENVIRONMENT=DEV` and a loopback `DEV_POSTGRES_HOST`. They apply the idempotent operational schema, create unique temporary PostgreSQL objects, and clean them up:

```powershell
$env:RUN_POSTGRES_INTEGRATION_TESTS = "1"
try {
    uv run python -m unittest discover -s tests/public -p test_postgres_recovery.py -v
}
finally {
    Remove-Item Env:\RUN_POSTGRES_INTEGRATION_TESTS -ErrorAction SilentlyContinue
}
```

Do not point these integration tests at production. They are guarded in code to accept only a local DEV PostgreSQL target.

GitHub Actions runs the public suite and the opt-in PostgreSQL recovery tests on pushes and pull requests, using PostgreSQL 18.7 and the locked dependencies from `uv.lock`.

## Adding or changing an IGDB entity

1. Add a `BaseIGDBSchema` subclass under `src/igdb/models/`, declaring its IGDB endpoint, fields, and any model metadata such as `_full_load`, `_conserve_history`, and `_index_at`.
2. Export the class from `src/igdb/models/__init__.py`. This registry is the source used by the pipeline to discover entities.
3. Review the generated DDL and data shape in `build_pg_query()`. Non-SCD2 list fields are mapped to generated relationship tables; SCD2 models retain list fields as arrays.
4. Add focused tests for the query, schema snapshot, data transformation, and any special history/index behavior. Use mocked API responses in unit tests rather than making tests depend on live IGDB.
5. Run the public suite. If the change affects PostgreSQL writes or recovery behavior, run the opt-in PostgreSQL integration tests against the local DEV database.

The pipeline creates missing entity tables and manages indexes declared on models. It does not generally alter existing columns or migrate stored data. Treat breaking schema changes as explicit database migrations; do not assume schema-history logging performs one.

## Operational state to inspect

The `logs` schema is the starting point when diagnosing a run:

- `ingestion_runs`: layer-level run status and error message.
- `batch_logs`: RAW page attempts, query cursor/offset, outcome, and file metadata.
- `ingestion_checkpoints`: independent RAW and ANALYTICS progress per model.
- `fallback_events`: replay requests, queue state, and errors.
- `schema_history`: model schema snapshots and detected changes.
- `data_quality_results`: per-batch DQ rule status, affected-row count, and message.

The dashboard exposes run history, batch history, checkpoints, replay events, schema history, data-quality results, and analytics endpoints. It is a read/operations UI, not the pipeline scheduler. The Data Quality tab shows the latest 100 rule outcomes.
