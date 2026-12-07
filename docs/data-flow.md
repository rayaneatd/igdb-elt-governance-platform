# Data flow and recovery

This page describes the implemented processing path and its limits. It does not claim exactly-once delivery.

## 1. RAW extraction

1. `main.py` starts the RAW worker and ANALYTICS consumer concurrently.
2. The RAW worker loads registered schemas and their RAW checkpoints, unless a pending replay exists for a model.
3. Each API request uses the model endpoint and an Apicalypse query with a maximum page size of 500. Incremental queries sort by `updated_at` ascending and use an inclusive `updated_at >= checkpoint` filter.
4. IGDB responses are validated for `id` and `updated_at`. Non-empty pages are written as JSON to `data/IGDB/{endpoint}/year=YYYY/month=MM/day=DD/{cursor}_{offset}.json`.
5. After the write, the attempt is recorded in `logs.batch_logs`: `SUCCESS` for a stored non-empty page, `EMPTY` for no records, and `FAILED` on an extraction or storage error.

The IGDB client retries timeouts, connection errors, rate limits, and server errors up to four total attempts. For HTTP 429 responses it uses `Retry-After` when available. Other 4xx responses are treated as client errors and are not retried. A token bucket limits requests to four per second within the process.

## 2. RAW progress

RAW and ANALYTICS have independent rows in `logs.ingestion_checkpoints`, keyed by table name and layer.

| Layer | Progress used to continue |
| --- | --- |
| RAW | `current_watermark`, `offset_val`, and the saved record ID metadata in the per-table checkpoint. Queries use the watermark and offset; `updated_at` is the source cursor. |
| ANALYTICS | `last_batch_id`, plus `current_watermark` for reporting and targeted replay bounds. The ordinary consumer selects successful RAW batches with a greater `batch_id`. |

For a full RAW page, the stored page and its batch log exist before progress is advanced. At the end of a shorter or empty page, the normal incremental RAW watermark is saved; fallback runs update the event state instead of the normal checkpoint. When paging reaches the configured offset boundary, the query cursor advances to the greatest `updated_at` observed and the offset resets. The inclusive watermark intentionally rereads boundary records.

If the process stops after the RAW write but before checkpoint advancement, a later query can fetch that boundary again. Storage paths can be overwritten on a retry for the same date, cursor, and offset. ANALYTICS may also see multiple successful log rows for repeated pages; database key constraints and upserts handle normal duplicate deliveries.

## 3. ANALYTICS load

The consumer queries `logs.batch_logs` for RAW entries with status `SUCCESS` and a `batch_id` greater than the ANALYTICS checkpoint, then reads the corresponding raw object paths. A missing object for a successful log is an error, not an empty batch.

For each non-empty batch group, the loader evaluates and persists three checks against the incoming rows before schema casting or deduplication:

1. `id_not_null` fails if `id` is absent or null.
2. `updated_at_unix_seconds` fails if `updated_at` is absent, null, non-numeric, negative, non-finite, or fractional.
3. `duplicate_ids` warns about repeated non-null IDs. This is non-blocking because the existing deduplication deliberately keeps the row with the newest `updated_at`.

Results are written to `logs.data_quality_results`, tied to the ANALYTICS run, table, and maximum batch ID. A failed rule blocks the target write and checkpoint advancement; the result remains available for review. The dashboard's Data Quality tab reads the latest 100 results from `/api/data-quality`. Passing a batch does not validate relationship IDs or guarantee full business correctness.

After checks pass, the loader aligns incoming columns to the registered model, filling absent fields with nulls and dropping undeclared fields; deduplicates repeated entity IDs; writes a PostgreSQL staging table and upserts into the target; then advances the ANALYTICS checkpoint after the target write succeeds.

For regular tables, conflicts are resolved on `id`. Game history uses `id` and the IGDB `updated_at` timestamp as the version key; a newer version closes the prior current version. List fields on non-SCD2 models are extracted to generated relationship tables. Game relationship arrays remain on the SCD2 game row.

## Checkpoint assumptions and limitations

- Inclusive `updated_at >= checkpoint` reads are intended to avoid losing records at a timestamp boundary, at the cost of rereads.
- The cursor assumes relevant source changes have an `updated_at` at or above the saved watermark. A correction appearing later with an older timestamp can be missed; there is no periodic full reconciliation for incremental models.
- Source deletions are not applied. The project does not consume deletion events or maintain tombstones.
- Duplicate rows in a loaded input are reduced by ID and timestamp. Upserts make a repeated regular entity or same SCD2 version idempotent under the configured keys. This is not a claim that the whole distributed pipeline executes exactly once.
- DQ outcomes are recorded per rule and batch. Duplicate IDs are warnings, not load failures; invalid IDs and `updated_at` values block loading. There is no unresolved-relationship check because the current entity set does not guarantee complete reference coverage.
- Schema drift is recorded for review. It does not automatically migrate existing PostgreSQL tables or backfill new columns.

## Targeted replay events

Replay requests are stored in `logs.fallback_events` with a layer, table, start and end watermark, and status. They are selected in ascending `created_at`, with `event_id` as a deterministic tie-breaker; the oldest pending event for a table is selected during a run.

PostgreSQL advisory locks serialize RAW consumers with other RAW consumers, and ANALYTICS consumers with other ANALYTICS consumers. They do not lock the two layers against one another. One replay per table is selected in a pipeline run; remaining events wait for a later run. ANALYTICS pages a replay by increasing `batch_id`, marks it `COMPLETED` only after no more matching batches remain, then restores the normal checkpoint task for that table. At the next startup, events left `IN_PROGRESS` are returned to `PENDING`. A failed queue head blocks processing for the layer; newer replays are not allowed to pass it. Resolving a failed head currently requires operator intervention in PostgreSQL.

RAW replay requests filter records inclusively to `start_watermark <= updated_at <= end_watermark`, including for full-load models. ANALYTICS then selects successful RAW batches whose recorded query cursor is within the same inclusive range and whose `batch_id` is greater than the last batch processed for that event. The lower bound is inclusive because RAW records the query cursor and the first page uses the replay start watermark. Unit tests cover API query bounds, replay paging, and completion; PostgreSQL integration tests verify inclusive batch selection, pagination, and exclusion outside the range. Neither exercises a live IGDB replay end to end.

Replay processing is separate from the normal batch checkpoint. Review `src/database/fallback.py`, `src/handle_ingestion.py`, `src/database/analytics.py`, and `src/database/logs.py` when changing this contract.

## Run and failure state

- RAW extraction/storage failures are logged and raised; the RAW run is completed as `FAILED`.
- ANALYTICS load failures fail the ANALYTICS run. The ordinary batch checkpoint is not intentionally advanced before its target write.
- At pipeline startup, stale run rows still marked `RUNNING` are marked `FAILED`.
- Schema-change logging is best effort and reports failures through the alert helper; a failure to deliver the alert itself is not guaranteed to be swallowed.
- Discord alerts are sent by the alert helper; a valid `DISCORD_WEBHOOK_URL` is needed for alerts.

Integration tests in `tests/public/test_postgres_recovery.py` exercise real PostgreSQL upserts, checkpoint failures, SCD2 retries, replay queue ordering/locking, and replay range selection. They do not exercise live IGDB, a fresh Azurite service, or a deployed ADLS account.
