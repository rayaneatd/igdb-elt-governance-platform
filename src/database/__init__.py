"""
Database module for the Azure Market Insights ELT pipeline.

This module provides functions for interacting with the database, including:
- Initializing the database engine
- Executing SQL queries
- Reading from the database
- Updating the database
- Logging ingestion runs
- Logging batch executions
- Logging schema changes
- Getting checkpoints
- Upserting checkpoints
- Getting recent schema hashes
- Getting recent columns snapshots
- Getting pending fallback events
- Updating fallback event status
- Upserting fallback checkpoints
"""

from .analytics import consume_batches_to_postgres, ingest_batches_to_postgres
from .auth import init_database_engine
from .core import (
    execute_sql_from_file,
    execute_sql_from_string,
    read_from_db,
    update_into_db,
)
from .fallback import (
    fallback_queue_lock,
    get_pending_fallback_events,
    prepare_fallback_queue,
    update_fallback_event_status,
    upsert_fallback_checkpoint,
)
from .logs import (
    cleanup_orphan_runs,
    complete_ingestion_run,
    get_checkpoints,
    get_recent_columns_snapshot,
    get_recent_schema_hash,
    get_unconsumed_raw_batch_refs,
    get_unconsumed_raw_batches,
    log_batch,
    log_schema_change,
    start_ingestion_run,
    upsert_checkpoint,
)
from .types import AnalyticsTask, FallbackEvent, RawBatchRef, TableCheckpoint

__all__ = [
    "AnalyticsTask",
    "FallbackEvent",
    "RawBatchRef",
    "TableCheckpoint",
    "cleanup_orphan_runs",
    "complete_ingestion_run",
    "consume_batches_to_postgres",
    "execute_sql_from_file",
    "execute_sql_from_string",
    "fallback_queue_lock",
    "get_checkpoints",
    "get_pending_fallback_events",
    "get_recent_columns_snapshot",
    "get_recent_schema_hash",
    "get_unconsumed_raw_batch_refs",
    "get_unconsumed_raw_batches",
    "ingest_batches_to_postgres",
    "init_database_engine",
    "log_batch",
    "log_schema_change",
    "prepare_fallback_queue",
    "read_from_db",
    "start_ingestion_run",
    "update_fallback_event_status",
    "update_into_db",
    "upsert_checkpoint",
    "upsert_fallback_checkpoint",
]
