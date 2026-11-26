# IGDB Market Data Pipeline

I built this project to collect video game data from the IGDB API and make it easier to explore. It is a local portfolio project, not a production deployment.

## What it does

- Fetches games, companies, genres, platforms and release dates from IGDB.
- Saves raw API batches to Azurite locally, then transforms them with Polars and loads analytics tables into PostgreSQL.
- Tracks ingestion progress and batch history in PostgreSQL. Supports incremental runs and targeted replays.
- Provides a Flask dashboard for browsing market data and pipeline activity.

Game records retain history; related entities are loaded into PostgreSQL tables, with list relationships split into join tables.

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

## Current scope

The project has local Docker-based infrastructure and tests for selected pipeline, model, batch-tracking and dashboard behavior. It has not been deployed to Azure, and its local setup should not be treated as production-ready.
