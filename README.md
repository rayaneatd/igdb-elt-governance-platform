# IGDB Market Data Pipeline

I built this project to collect video game data from IGDB, keep a raw copy of each API batch and make the data easier to explore. It is a local portfolio project; Azure deployment has not been completed.

## Pipeline contract

For the configured IGDB entities, the pipeline fetches API pages, stores successful responses as raw JSON, then transforms and loads available raw batches into PostgreSQL. RAW ingestion and ANALYTICS consumption have separate per-table checkpoints, so progress in one layer does not stand in for progress in the other.

In incremental analytics runs, successful raw batches are discovered by their monotonic `batch_id`. The loader applies each entity's model schema, deduplicates records, checks primary keys, extracts list relationships into join tables and upserts data through PostgreSQL staging tables. Games use an SCD2 table keyed by `id` and IGDB's `updated_at`; newer versions close the previous current version. Other configured entities use regular tables. Targeted time-window replays are tracked separately from the normal incremental checkpoint.

RAW incremental queries use an inclusive `updated_at >= checkpoint` watermark and sort by `updated_at` ascending. That deliberately rereads records at the boundary; primary-key upserts and the SCD2 key (`id`, `_valid_from`) make retries idempotent, while duplicate IDs within a batch are reduced to the newest `updated_at`. This assumes IGDB exposes a useful, increasing `updated_at`: a correction arriving later with an older timestamp than the checkpoint can be missed. The pipeline also has no deletion/tombstone handling, so source deletions are not reflected automatically.

The pipeline records run and batch history in PostgreSQL. IGDB schema signatures and detected column changes are recorded for review; this is an audit mechanism, not automatic schema migration. The Flask dashboard exposes market data and pipeline activity.

### Failure and recovery boundaries

- RAW API page attempts are recorded as `SUCCESS` only after a non-empty page is saved, `EMPTY` when IGDB returns no records, or `FAILED` on an error. Empty responses are not offered to the analytics consumer. A raw page is saved before the normal RAW checkpoint is advanced.
- ANALYTICS advances its batch checkpoint after loading a batch, and records the consumer run as failed when batch processing raises an error.
- RAW table-level errors are logged and re-raised to the run-level handler, which marks the run as failed.
- Pending replays are selected oldest-first per table, with event ID as a deterministic tie-breaker. PostgreSQL advisory locks serialize consumers within each layer. One replay per table is selected per pipeline run; a failed queue head blocks that layer rather than allowing newer events to pass. Interrupted `IN_PROGRESS` events are returned to `PENDING` on the next run.

Unit tests inject storage and checkpoint failures. Opt-in PostgreSQL integration tests exercise real staging-table upserts and checkpoint writes, including a retry after a checkpoint failure and SCD2 version history. They do not test live Azurite or prove end-to-end exactly-once delivery.

## How it fits together

`IGDB API → raw JSON in Azurite → Polars transformations → PostgreSQL → Flask dashboard`

Docker Compose starts PostgreSQL and Azurite for local development. The code also includes an Azure Data Lake Storage client path, but deployment to Azure has not been completed or verified.

## Stack

Python 3.13+, IGDB API, Polars, Patito, PostgreSQL, Azure Storage SDK, Flask, Docker Compose and uv.

## Run locally

You will need Python 3.13+, [uv](https://docs.astral.sh/uv/) and Docker. Create an IGDB application in the [Twitch Developer Console](https://dev.twitch.tv/console/apps) to get API credentials.

```powershell
Copy-Item example.env .env
```

Add your `TWITCH_CLIENT_ID` and `TWITCH_CLIENT_SECRET` to `.env`, then start the local services and install dependencies:

```powershell
docker compose up -d
uv sync
uv run python main.py
```

To open the dashboard, start it in a separate terminal:

```powershell
uv run python app/server.py
```

The dashboard is available at `http://localhost:5000`. It is intended for local development; do not expose it publicly.

Run the public test suite with:

```powershell
uv run python -m unittest discover tests/public
```

The PostgreSQL recovery integration test is opt-in and only runs against the configured local DEV database. Start PostgreSQL, apply the log schema, then run:

```powershell
$env:RUN_POSTGRES_INTEGRATION_TESTS = "1"
uv run python -m unittest discover -s tests/public -p test_postgres_recovery.py -v
Remove-Item Env:\RUN_POSTGRES_INTEGRATION_TESTS
```

## Current scope

The project has local Docker-based infrastructure and tests for selected pipeline, model, batch-tracking and dashboard behavior. It has not been deployed to Azure, and its local setup should not be treated as production-ready.
