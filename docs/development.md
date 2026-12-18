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

Set `TWITCH_CLIENT_ID` and `TWITCH_CLIENT_SECRET` in `.env`. The example config selects `ENVIRONMENT=DEV`, points PostgreSQL at `localhost:5432`, and uses the Azurite development connection string. Replace the placeholder Flask key and dashboard passwords with unique local values before starting the dashboard; startup rejects missing or placeholder values. The local `.env` is ignored by Git; do not commit it or expose the debug-mode app.

Start the services and install the locked Python dependencies. Compose publishes PostgreSQL and Azurite only on `127.0.0.1`; other machines on the network cannot connect through the host's published ports.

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

Open `http://localhost:5000`. In `ENVIRONMENT=DEV`, the dashboard uses Flask debug mode and listens on `127.0.0.1` by default. `FLASK_HOST` can override the bind address; do not set it to `0.0.0.0` on an untrusted network.

## Run the dashboard with a production WSGI server

The Flask app is available to WSGI servers as `app.server:app`. On a Linux host, install the locked dependencies and run Gunicorn:

```sh
uv sync --locked
uv run gunicorn --bind "0.0.0.0:${PORT:-8000}" --access-logfile - --error-logfile - app.server:app
```

Set `ENVIRONMENT=PROD` and provide `FLASK_SECRET_KEY` (at least 32 characters), `ADMIN_USERNAME`, `ADMIN_PASSWORD`, `VIEWER_USERNAME`, and `VIEWER_PASSWORD` through the host's environment or secret store. Startup in every environment refuses a missing or placeholder key, missing dashboard credentials, passwords shorter than 12 characters, and identical admin/viewer usernames. DEV also refuses non-loopback binds; production disables Flask debug mode and marks session cookies `Secure`, `HttpOnly`, and `SameSite=Lax`. Application logs go to standard output. `/health` is a liveness endpoint and does not check the database.

The application reads configuration from environment variables in every environment. `.env` is just a convenient local source loaded by `python-dotenv`; it is not the production secrets store. On Azure, keep the same variable names but provide secret values through the hosting configuration or Azure Key Vault integration rather than copying the local `.env` file.

Gunicorn requires a Unix-like host; the existing `uv run python app/server.py` command remains the local development entry point. This prepares a portable Linux WSGI runtime but does not configure or verify an Azure deployment.

## Tests

Run Ruff and the regular `unittest` suite locally. Neither requires the live IGDB API:

```powershell
uv run ruff check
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

GitHub Actions runs Ruff, the public suite, and the opt-in PostgreSQL recovery tests on pushes and pull requests, using PostgreSQL 18.7 and the locked dependencies from `uv.lock`.

## Build and publish container images

Two Dockerfiles provide distinct runtime environments:

- `Dockerfile.pipeline` installs the `pipeline` dependency group and runs `python main.py` as a non-root user.
- `Dockerfile.web` installs the `web` dependency group and runs Gunicorn on port 8000 as a non-root user.

The `common` dependency group contains the database, environment, and alerting dependencies shared by both processes. Local `uv sync` installs the default groups for development; each Dockerfile selects only its runtime group from the lockfile. The web dependency boundary is covered by `tests/public/test_container_dependency_boundary.py`.

Build from the repository root:

```powershell
docker build -f Dockerfile.pipeline -t azure-market-insights-elt-pipeline .
docker build -f Dockerfile.web -t azure-market-insights-elt-web .
```

The `.dockerignore` excludes local environments, tests, documentation, caches, and `.env` files from the build context. Never pass production secrets as build arguments or copy them into an image; configure them at runtime through the hosting platform.

`.github/workflows/containers.yml` builds both images on pull requests without pushing. Pushes to `main`, version tags (`v*`), and manual workflow runs publish the pipeline and web images to GHCR using `GITHUB_TOKEN`. The workflow uses separate GitHub Actions build caches for the two images and emits branch/tag, commit-SHA, and default-branch `latest` tags. GHCR package visibility and Container Apps deployment are separate configuration steps and are not performed by this workflow.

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
