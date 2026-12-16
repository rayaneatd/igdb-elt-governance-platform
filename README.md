# IGDB Market Data Pipeline

A local ELT project that collects selected video game data from IGDB, stores raw API pages in Azurite, loads them into PostgreSQL, and serves a Flask dashboard.

```text
IGDB API -> raw JSON (Azurite) -> Polars -> PostgreSQL -> Flask dashboard
```

The pipeline currently targets games, companies, genres, platforms, and release dates. It includes separate RAW and ANALYTICS progress tracking, retry-safe database upserts, and an SCD2 history table for games. The local setup and its limits are documented; Azure deployment has not been completed or verified.

## Run locally

You need Python 3.13+, [uv](https://docs.astral.sh/uv/), Docker, and IGDB API credentials from the [Twitch Developer Console](https://dev.twitch.tv/console/apps).

```powershell
Copy-Item example.env .env
```

Replace the Flask placeholder key and passwords in `.env`, then add your Twitch credentials. PostgreSQL and Azurite ports are bound to loopback for local access. Start the local services, install dependencies, and create the Azurite `data` container if this is a fresh local volume:

```powershell
docker compose up -d
uv sync
uv run python -c "from azure.storage.blob import BlobServiceClient; from src.config import dev_STORAGE_CONNECTION_STRING; c=BlobServiceClient.from_connection_string(dev_STORAGE_CONNECTION_STRING).get_container_client('data'); c.create_container() if not c.exists() else None"
uv run python main.py
```

Start the dashboard in another terminal with `uv run python app/server.py`. It listens on `http://localhost:5000` by default in development. The example configuration must be replaced with a unique Flask key and dashboard passwords before startup. For a Linux production runtime, use the WSGI server command documented in [docs/development.md](docs/development.md).

## Tests

Run the public suite:

```powershell
uv run python -m unittest discover -s tests/public -v
```

The PostgreSQL recovery tests are opt-in and require a local DEV PostgreSQL database. They apply the operational schema and create and clean up uniquely named test objects:

```powershell
$env:RUN_POSTGRES_INTEGRATION_TESTS = "1"
uv run python -m unittest discover -s tests/public -p test_postgres_recovery.py -v
Remove-Item Env:\RUN_POSTGRES_INTEGRATION_TESTS
```

## Documentation

See [the documentation index](docs/README.md) for the architecture, data flow and recovery behavior, local development setup, and contribution notes.
