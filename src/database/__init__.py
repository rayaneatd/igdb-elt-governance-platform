"""Lazy public exports for database helpers.

Keeping this package initializer lightweight lets the dashboard import its
database connection helper without also loading the ELT transformation stack.
"""

from importlib import import_module
from typing import Any

_EXPORTS = {
    "AnalyticsTask": ("types", "AnalyticsTask"),
    "FallbackEvent": ("types", "FallbackEvent"),
    "RawBatchRef": ("types", "RawBatchRef"),
    "TableCheckpoint": ("types", "TableCheckpoint"),
    "cleanup_orphan_runs": ("logs", "cleanup_orphan_runs"),
    "complete_ingestion_run": ("logs", "complete_ingestion_run"),
    "consume_batches_to_postgres": ("analytics", "consume_batches_to_postgres"),
    "execute_sql_from_file": ("core", "execute_sql_from_file"),
    "execute_sql_from_string": ("core", "execute_sql_from_string"),
    "fallback_queue_lock": ("fallback", "fallback_queue_lock"),
    "get_checkpoints": ("logs", "get_checkpoints"),
    "get_pending_fallback_events": ("fallback", "get_pending_fallback_events"),
    "get_recent_columns_snapshot": ("logs", "get_recent_columns_snapshot"),
    "get_recent_schema_hash": ("logs", "get_recent_schema_hash"),
    "get_unconsumed_raw_batch_refs": ("logs", "get_unconsumed_raw_batch_refs"),
    "get_unconsumed_raw_batches": ("logs", "get_unconsumed_raw_batches"),
    "ingest_batches_to_postgres": ("analytics", "ingest_batches_to_postgres"),
    "init_database_engine": ("auth", "init_database_engine"),
    "log_batch": ("logs", "log_batch"),
    "log_schema_change": ("logs", "log_schema_change"),
    "prepare_fallback_queue": ("fallback", "prepare_fallback_queue"),
    "read_from_db": ("core", "read_from_db"),
    "start_ingestion_run": ("logs", "start_ingestion_run"),
    "update_fallback_event_status": ("fallback", "update_fallback_event_status"),
    "update_into_db": ("core", "update_into_db"),
    "upsert_checkpoint": ("logs", "upsert_checkpoint"),
    "upsert_fallback_checkpoint": ("fallback", "upsert_fallback_checkpoint"),
}

__all__ = [
    *_EXPORTS,
]


def __getattr__(name: str) -> Any:
    try:
        module_name, attribute_name = _EXPORTS[name]
    except KeyError as error:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from error

    value = getattr(import_module(f".{module_name}", __name__), attribute_name)
    globals()[name] = value
    return value
