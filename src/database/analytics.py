# 1. native
import io
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from hashlib import sha256
from typing import Literal

# 2. third party
import polars as pl
import patito as pt
from azure.storage.blob import BlobServiceClient
from azure.storage.filedatalake import DataLakeServiceClient
from psycopg_pool import ConnectionPool 

# 3. local
from src.igdb.models import BaseIGDBSchema
from src.database.core import (
    DatabaseSchema, 
    _validate_identifier,
    execute_sql_from_string, 
    update_into_db
)
from src.datalake.functions import (
    Containers,
    read_from_raw 
)
from .types import AnalyticsTask, DataQualityResult, RawBatchRef
from src.database.logs import (
    get_checkpoints, 
    upsert_checkpoint, 
    get_unconsumed_raw_batches,
    get_unconsumed_raw_batch_refs,
    log_data_quality_results,
    start_ingestion_run,
    complete_ingestion_run
)
from src.database.fallback import (
    get_pending_fallback_events, 
    fallback_queue_lock,
    prepare_fallback_queue,
    update_fallback_event_status, 
    upsert_fallback_checkpoint
)
from src.utils.alerting import (
    AlertLevel, 
    log_to_discord
)
from src.utils.types import _LIST_RE


def _get_watermark_dict(db_pool: ConnectionPool) -> dict[type, AnalyticsTask]:
    """
    Retrieves execution parameters for the ANALYTICS layer per table.
    Combines fallback events for tables that have them with standard incremental checkpoints for the rest.
    Pure read-only query without side effects.
    """
    defined_classes = BaseIGDBSchema.__subclasses__()
    pending_events = get_pending_fallback_events(db_pool, layer='ANALYTICS')
    checkpoints = get_checkpoints(db_pool, layer='ANALYTICS')

    # Index pending fallback events by table_name for O(1) lookup
    fallback_map = {}
    for event in pending_events:
        fallback_map.setdefault(event.table_name, event)

    resolved: dict[type, AnalyticsTask] = {}

    for cls in defined_classes:
        name = cls.__name__
        
        # 1. Table has a PENDING fallback event
        if name in fallback_map:
            event = fallback_map[name]
            resolved[cls] = AnalyticsTask(
                start_watermark=event.start_watermark,
                end_watermark=event.end_watermark,
                is_fallback=True,
                event_id=event.event_id,
                last_batch_id=0
            )
        # 2. Standard continuous incremental checkpoint
        else:
            ckpt = checkpoints.get(name)
            current_ts = ckpt.current_watermark if (ckpt and ckpt.current_watermark > 0) else cls._starting_point
            resolved[cls] = AnalyticsTask(
                start_watermark=current_ts,
                end_watermark=None,
                is_fallback=False,
                event_id=None,
                last_batch_id=ckpt.last_batch_id if ckpt else 0
            )

    return resolved


def ensure_schema(db_pool: ConnectionPool) -> None:
    """Ensures target Postgres tables and M2M join tables exist for all models."""
    classes = BaseIGDBSchema.__subclasses__()

    # Snapshot existing tables
    rows = execute_sql_from_string(
        pool=db_pool,
        query="SELECT table_name FROM information_schema.tables WHERE table_schema=%s",
        params=(DatabaseSchema.ANALYTICS.value,),
        fetch=True
    )
    existing = {r[0] for r in rows} if rows else set()

    for cls in classes:
        base = cls._endpoint.strip('/').replace('/', '_')
        scd1 = base
        scd2 = f"{base}_scd2"
        target = cls.get_table_name()
        other = scd2 if target == scd1 else scd1

        if other in existing and target not in existing:
            raise RuntimeError(
                f"[SCD SWITCH BLOQUÉ] {base}: {other} existe déjà, tu veux créer {target}. "
                f"Fais une migration manuelle, pas un switch de flag."
            )

        query = cls.build_pg_query()
        execute_sql_from_string(pool=db_pool, query=query)
        sync_table_indexes(db_pool=db_pool, model=cls)


def sync_table_indexes(db_pool: ConnectionPool, model: type[BaseIGDBSchema]) -> None:
    """
    Synchronizes indexes for a given model schema in PostgreSQL.

    Dynamically creates newly added indexes and drops obsolete ones that match
    the model's managed naming prefix (idx_{table_name}_%).
    Primary keys, unique constraints, and foreign key junction tables are never dropped.
    """
    schema = DatabaseSchema.ANALYTICS.value
    table_name = model.get_table_name()
    expected_indexes = {
        model.get_index_name(cols): cols
        for cols in model.get_indexes()
    }

    # Query existing managed indexes on the target table
    query_existing = """
        SELECT i.relname AS index_name
        FROM pg_class t
        JOIN pg_index ix ON t.oid = ix.indrelid
        JOIN pg_class i ON i.oid = ix.indexrelid
        JOIN pg_namespace n ON n.oid = t.relnamespace
        LEFT JOIN pg_constraint c ON c.conindid = ix.indexrelid
        WHERE n.nspname = %s
          AND t.relname = %s
          AND c.conindid IS NULL
          AND ix.indisprimary = FALSE
          AND i.relname LIKE %s;
    """
    managed_prefix = f"idx_{table_name}_%"
    rows = execute_sql_from_string(
        pool=db_pool,
        query=query_existing,
        params=(schema, table_name, managed_prefix),
        fetch=True
    )
    existing_indexes = {r[0] for r in rows} if rows else set()

    # Drop obsolete indexes removed from _index_at
    to_drop = existing_indexes - set(expected_indexes.keys())
    for idx_name in to_drop:
        _validate_identifier(idx_name, "index")
        execute_sql_from_string(
            pool=db_pool,
            query=f'DROP INDEX IF EXISTS "{schema}"."{idx_name}";'
        )

    # Create newly added indexes
    to_create = set(expected_indexes.keys()) - existing_indexes
    for idx_name in to_create:
        cols = expected_indexes[idx_name]
        cols_str = ", ".join(f'"{c}"' for c in cols)
        execute_sql_from_string(
            pool=db_pool,
            query=f'CREATE INDEX IF NOT EXISTS {idx_name} ON "{schema}"."{table_name}" ({cols_str});'
        )


def download_and_parse_batches(
    azure_client: DataLakeServiceClient | BlobServiceClient,
    Model: type,
    paths: list[str]
) -> pl.DataFrame:
    """Downloads raw json blobs from ADLS and parses them into a Polars DataFrame."""
    if not paths:
        return pl.DataFrame()

    def _download(path: str) -> bytes | None:
        return read_from_raw(azure_client, Containers.Data.value, path)

    with ThreadPoolExecutor(max_workers=8) as executor:
        raw_blobs = list(executor.map(_download, paths))

    missing = [p for p, b in zip(paths, raw_blobs) if b is None]
    if missing:
        log_to_discord(
            f"{len(missing)} batch(es) marked SUCCESS in batch_logs but "
            f"missing from ADLS for {Model.__name__}: {missing[:5]}"
            f"{'...' if len(missing) > 5 else ''}",
            AlertLevel.ERROR,
        )
        raise FileNotFoundError(
            f"Missing raw blob(s) for {Model.__name__}: {len(missing)} file(s)"
        )

    frames = [pl.read_json(io.BytesIO(b), infer_schema_length=None) for b in raw_blobs if b is not None]
    return pl.concat(frames, how='diagonal_relaxed') if frames else pl.DataFrame()


def get_data_from_datalake(
    azure_client: DataLakeServiceClient | BlobServiceClient,
    db_pool: ConnectionPool,
    Model: type,
    task: AnalyticsTask,
) -> pl.DataFrame:
    """
    Reads raw bronze batches from ADLS for a specific model and watermark
    range, and returns them concatenated into a single DataFrame.
    """
    paths = get_unconsumed_raw_batches(
        pool=db_pool,
        table_name=Model.__name__,
        endpoint=Model._endpoint,
        start_watermark=task.start_watermark,
        end_watermark=task.end_watermark,
        full_load=Model._full_load
    )
    return download_and_parse_batches(azure_client, Model, paths)



def _stringify_for_hash(df: pl.DataFrame, column: str) -> pl.Expr:
    dtype = df.schema[column]
    if isinstance(dtype, pl.List):
        return (
            pl.col(column)
            .list.eval(pl.element().cast(pl.Utf8))
            .list.sort()
            .list.join(",")
            .fill_null("")
        )
    return pl.col(column).cast(pl.Utf8).fill_null("")

def enforce_schema_and_types(Model: type, df: pl.DataFrame) -> pl.DataFrame:
    """
    Leverages schema predictability to align the DataFrame with Model fields:
    - Fills missing declared fields with nulls.
    - Retains only fields declared on Model.
    - Adds technical audit columns (_ingested_at, _hash).
    """
    if df.is_empty():
        return df

    expected_fields = list(Model.model_fields.keys())
    exprs = []

    for name in expected_fields:
        if name in df.columns:
            exprs.append(pl.col(name))
        else:
            exprs.append(pl.lit(None).alias(name))

    aligned_df = df.select(exprs)
    
    aligned_df = pt.DataFrame(aligned_df).set_model(Model).cast()

    # Compute row hashes for data lineage/change tracking
    hash_expr = pl.concat_str(
        [_stringify_for_hash(aligned_df, c) for c in expected_fields],
        separator="|"
    ).map_elements(lambda s: sha256(s.encode("utf-8")).hexdigest(), return_dtype=pl.Utf8)

    now_ts = datetime.now(timezone.utc)
    
    return aligned_df.with_columns([
        pl.lit(now_ts).alias("_ingested_at"),
        hash_expr.alias("_hash")
    ])


def deduplicate_records(df: pl.DataFrame) -> pl.DataFrame:
    """
    Deduplicates records on entity 'id', preserving the most recent record.
    Sorts by updated_at before deduplication to ensure deterministic output
    regardless of batch input order.
    """
    if df.is_empty() or "id" not in df.columns:
        return df
    if "updated_at" in df.columns:
        df = df.sort("updated_at", descending=False)
    return df.unique(subset=["id"], keep="last")


def extract_m2m_relationships(Model: type, df: pl.DataFrame) -> dict[str, pl.DataFrame]:
    """
    For non-SCD2 models (_conserve_history=False), extracts list fields (e.g. genres, platforms)
    into exploded DataFrames for junction tables (e.g. game_genres).
    """
    if df.is_empty() or Model._conserve_history or "id" not in df.columns:
        return {}

    base_name = Model._endpoint.strip('/').replace('/', '_')
    singular_base = Model._to_singular(base_name)
    m2m_dfs: dict[str, pl.DataFrame] = {}

    for field_name, info in Model.model_fields.items():
        pl_type = Model._convert_to_polar_types(info.annotation)
        match = _LIST_RE.match(pl_type)
        if not match:
            continue

        singular_rel = Model._to_singular(field_name)
        m2m_table_name = f"{singular_base}_{field_name}"

        if field_name in df.columns:
            m2m_df = (
                df.select(["id", field_name])
                .explode(field_name)
                .drop_nulls(subset=[field_name])
                .rename({
                    "id": f"{singular_base}_id",
                    field_name: f"{singular_rel}_id"
                })
                .unique()
            )
            if not m2m_df.is_empty():
                m2m_dfs[m2m_table_name] = m2m_df

    return m2m_dfs


def run_dq_checks(df: pl.DataFrame) -> list[DataQualityResult]:
    """Evaluates blocking key/timestamp rules and reports duplicates for deduplication."""
    if df.is_empty():
        return []

    results: list[DataQualityResult] = []
    if "id" not in df.columns:
        invalid_ids = df.height
    else:
        invalid_ids = df["id"].null_count()
    results.append(
        DataQualityResult(
            check_name="id_not_null",
            status="FAILED" if invalid_ids else "PASSED",
            affected_rows=invalid_ids,
            message=(
                "Every record must have a non-null id."
                if invalid_ids
                else "All records have a non-null id."
            ),
        )
    )

    if "updated_at" not in df.columns:
        invalid_timestamps = df.height
    else:
        timestamps = df["updated_at"].cast(pl.Float64, strict=False)
        invalid_timestamps = int(
            (
                timestamps.is_null()
                | ~timestamps.is_finite().fill_null(False)
                | (timestamps < 0).fill_null(False)
                | (timestamps != timestamps.floor()).fill_null(False)
            ).sum()
        )
    results.append(
        DataQualityResult(
            check_name="updated_at_unix_seconds",
            status="FAILED" if invalid_timestamps else "PASSED",
            affected_rows=invalid_timestamps,
            message=(
                "updated_at must be a non-negative integer Unix timestamp."
                if invalid_timestamps
                else "All records have a valid updated_at Unix timestamp."
            ),
        )
    )

    if "id" not in df.columns:
        duplicate_ids = 0
    else:
        non_null_ids = df.filter(pl.col("id").is_not_null())["id"]
        duplicate_ids = non_null_ids.len() - non_null_ids.n_unique()
    results.append(
        DataQualityResult(
            check_name="duplicate_ids",
            status="WARNING" if duplicate_ids else "PASSED",
            affected_rows=duplicate_ids,
            message=(
                "Repeated ids will be reduced by the existing latest-updated_at deduplication."
                if duplicate_ids
                else "No repeated ids were found."
            ),
        )
    )
    return results


def upsert_into_postgres(
    db_pool: ConnectionPool,
    schema: DatabaseSchema | str,
    table_name: str,
    df: pl.DataFrame,
    conflict_columns: list[str],
    is_m2m: bool = False,
    is_scd2: bool = False,
) -> None:
    """
    Idempotent database loading pattern:
    1. Writes DataFrame to a temporary staging table (_staging_<table_name>).
    2. Performs ON CONFLICT upsert from staging into the target table.
    3. Cleans up staging table in a finally block (always runs).
    """
    if df.is_empty():
        return

    schema_name = _validate_identifier(
        schema.value if isinstance(schema, DatabaseSchema) else schema, "schema"
    )
    table_name = _validate_identifier(table_name, "table")
    staging_table = f"_staging_{table_name}"

    # Write to staging table (replace ensures idempotency on retry)
    update_into_db(
        schema=schema,
        table=staging_table,
        df=df,
        if_table_exists="replace"
    )

    try:
        cols = [f'"{c}"' for c in df.columns]
        cols_str = ", ".join(cols)
        conflict_str = ", ".join(f'"{c}"' for c in conflict_columns)

        if is_m2m:
            on_conflict_clause = "DO NOTHING"
        else:
            update_assignments = [f'{c} = EXCLUDED.{c}' for c in cols if c.strip('"') not in conflict_columns]
            on_conflict_clause = (
                f"DO UPDATE SET {', '.join(update_assignments)}"
                if update_assignments
                else "DO NOTHING"
            )

        upsert_query = f"""
            INSERT INTO {schema_name}.{table_name} ({cols_str})
            SELECT {cols_str} FROM {schema_name}.{staging_table}
            ON CONFLICT ({conflict_str}) {on_conflict_clause};
        """
        if is_scd2:
            transition_query = f"""
                UPDATE {schema_name}.{table_name} AS current
                SET "_valid_to" = staged."_valid_from",
                    "_is_current" = FALSE
                FROM {schema_name}.{staging_table} AS staged
                WHERE current."id" = staged."id"
                  AND current."_is_current" = TRUE
                  AND current."_valid_from" < staged."_valid_from";
            """
            upsert_query = transition_query + upsert_query
        execute_sql_from_string(pool=db_pool, query=upsert_query)

    finally:
        cleanup_query = f"DROP TABLE IF EXISTS {schema_name}.{staging_table};"
        execute_sql_from_string(pool=db_pool, query=cleanup_query)
def load_table_dataframe_to_postgres(
    db_pool: ConnectionPool,
    Model: type,
    task: AnalyticsTask,
    raw_df: pl.DataFrame,
    run_id: str,
    max_batch_id: int = 0
) -> int:
    """
    Applies schema enforcement, deduplication, M2M relationship extraction,
    DQ assertions, and idempotent Postgres loading for a single table batch.
    Updates checkpoints and watermark upon success.
    """
    if raw_df.is_empty():
        return 0

    table_name = Model.get_table_name()
    dq_results = run_dq_checks(df=raw_df)
    log_data_quality_results(
        pool=db_pool,
        run_id=run_id,
        table_name=Model.__name__,
        batch_id=max_batch_id,
        records_count=raw_df.height,
        results=dq_results,
    )
    failed_checks = [result for result in dq_results if result.status == "FAILED"]
    if failed_checks:
        failure_summary = "; ".join(
            f"{result.check_name}: {result.affected_rows} row(s). {result.message}"
            for result in failed_checks
        )
        log_to_discord(
            f"DQ Check Failed for {Model.__name__}: {failure_summary}",
            AlertLevel.ERROR,
        )
        if task.is_fallback and task.event_id:
            update_fallback_event_status(
                db_pool,
                task.event_id,
                status="FAILED",
                error_message=failure_summary,
            )
        raise ValueError(f"DQ checks failed for {Model.__name__}: {failure_summary}")

    aligned_df = enforce_schema_and_types(Model=Model, df=raw_df)
    clean_df = deduplicate_records(df=aligned_df)
    m2m_dfs = extract_m2m_relationships(Model=Model, df=clean_df)

    if Model._conserve_history:
        if "updated_at" not in clean_df.columns or clean_df["updated_at"].null_count() > 0:
            raise ValueError(
                f"SCD2 records for {Model.__name__} require a non-null updated_at value"
            )
        clean_df = clean_df.with_columns([
            pl.from_epoch(pl.col("updated_at"), time_unit="s")
            .dt.replace_time_zone("UTC")
            .alias("_valid_from"),
            pl.lit(
                None,
                dtype=pl.Datetime(time_unit="us", time_zone="UTC"),
            ).alias("_valid_to"),
            pl.lit(True).alias("_is_current"),
        ])

    # Drop list columns from main table if non-SCD2 (since list cols go into M2M tables)
    if not Model._conserve_history:
        main_df_cols = [
            c for c in clean_df.columns
            if c in Model.model_fields  # guard first to prevent KeyError on tech columns
            and not _LIST_RE.match(Model._convert_to_polar_types(Model.model_fields[c].annotation))
        ] + ["_ingested_at", "_hash"]
        main_df = clean_df.select(main_df_cols)
    else:
        main_df = clean_df

    # Idempotent Postgres Loading (Main Table + Junction Tables)
    conflict_cols = ["id", "_valid_from"] if Model._conserve_history else ["id"]

    if Model._full_load:
        update_into_db(schema=DatabaseSchema.ANALYTICS, table=table_name, df=main_df, if_table_exists="replace")
    else:
        upsert_into_postgres(
            db_pool=db_pool,
            schema=DatabaseSchema.ANALYTICS,
            table_name=table_name,
            df=main_df,
            conflict_columns=conflict_cols,
            is_scd2=Model._conserve_history,
        )

    for m2m_table, m2m_df in m2m_dfs.items():
        m2m_conflict = list(m2m_df.columns)
        upsert_into_postgres(
            db_pool=db_pool,
            schema=DatabaseSchema.ANALYTICS,
            table_name=m2m_table,
            df=m2m_df,
            conflict_columns=m2m_conflict,
            is_m2m=True
        )

    # Checkpoints and Fallbacks
    if task.is_fallback and task.event_id:
        update_fallback_event_status(
            db_pool,
            task.event_id,
            status="IN_PROGRESS",
            records_processed=len(main_df)
        )
    else:
        raw_max = main_df["updated_at"].max() if "updated_at" in main_df.columns else None
        new_watermark: int = int(raw_max) if isinstance(raw_max, (int, float)) else task.start_watermark
        if new_watermark < task.start_watermark:
            new_watermark = task.start_watermark

        upsert_checkpoint(
            pool=db_pool,
            table_name=Model.__name__,
            current_watermark=new_watermark,
            last_id=0,
            layer="ANALYTICS",
            offset_val=0,
            run_id=None,
            last_batch_id=max_batch_id
        )
        upsert_fallback_checkpoint(
            pool=db_pool, 
            table_name=Model.__name__, 
            layer='ANALYTICS', 
            fallback_watermark=new_watermark
        )
        task.start_watermark = new_watermark

    task.last_batch_id = max_batch_id
    return len(main_df)


def consume_batches_to_postgres(
    azure_client: DataLakeServiceClient | BlobServiceClient, 
    db_pool: ConnectionPool,
    stop_event: threading.Event | None = None,
    poll_interval: float = 1.0,
    batch_limit: int = 10,
) -> None:
    with fallback_queue_lock(db_pool, "ANALYTICS"):
        prepare_fallback_queue(db_pool, "ANALYTICS")
        _consume_batches_to_postgres_locked(
            azure_client=azure_client,
            db_pool=db_pool,
            stop_event=stop_event,
            poll_interval=poll_interval,
            batch_limit=batch_limit,
        )


def _consume_batches_to_postgres_locked(
    azure_client: DataLakeServiceClient | BlobServiceClient,
    db_pool: ConnectionPool,
    stop_event: threading.Event | None = None,
    poll_interval: float = 1.0,
    batch_limit: int = 10,
) -> None:
    """
    Streaming consumer: processes raw bronze batches from ADLS as soon as they land,
    transforms them with Polars, performs idempotent upserts into PostgreSQL,
    and updates checkpoints with monotonically increasing batch_id.
    """
    run_id = str(uuid.uuid4())
    start_ingestion_run(pool=db_pool, run_id=run_id, layer="ANALYTICS")
    
    run_status: Literal["COMPLETED", "FAILED"] = "COMPLETED"
    run_error = None

    try:
        ensure_schema(db_pool=db_pool)
        data_to_ingest: dict[type, AnalyticsTask] = _get_watermark_dict(db_pool)

        while True:
            batches_processed_round = 0

            for Model, task in data_to_ingest.items():
                refs = get_unconsumed_raw_batch_refs(
                    pool=db_pool,
                    table_name=Model.__name__,
                    endpoint=Model._endpoint,
                    last_batch_id=task.last_batch_id,
                    start_watermark=task.start_watermark,
                    end_watermark=task.end_watermark,
                    full_load=Model._full_load,
                    limit=batch_limit
                )

                if not refs:
                    if task.is_fallback and task.event_id:
                        checkpoint = get_checkpoints(
                            db_pool,
                            layer="ANALYTICS",
                        ).get(Model.__name__)
                        update_fallback_event_status(
                            db_pool,
                            task.event_id,
                            status="COMPLETED",
                        )
                        task.start_watermark = (
                            checkpoint.current_watermark
                            if checkpoint and checkpoint.current_watermark > 0
                            else Model._starting_point
                        )
                        task.last_batch_id = (
                            checkpoint.last_batch_id if checkpoint else 0
                        )
                        task.end_watermark = None
                        task.is_fallback = False
                        task.event_id = None
                    continue

                paths = [r.path for r in refs]
                max_batch_id = max(r.batch_id for r in refs)

                try:
                    raw_df = download_and_parse_batches(azure_client, Model, paths)
                    if not raw_df.is_empty():
                        records_count = load_table_dataframe_to_postgres(
                            db_pool=db_pool,
                            Model=Model,
                            task=task,
                            raw_df=raw_df,
                            run_id=run_id,
                            max_batch_id=max_batch_id
                        )
                        print(
                            f"[ANALYTICS] Processed {records_count} records for {Model.__name__} "
                            f"({len(refs)} batch(es), up to batch_id={max_batch_id})",
                            flush=True
                        )
                    else:
                        if task.is_fallback and task.event_id:
                            update_fallback_event_status(
                                db_pool,
                                task.event_id,
                                status="IN_PROGRESS",
                            )
                        else:
                            upsert_checkpoint(
                                pool=db_pool,
                                table_name=Model.__name__,
                                current_watermark=task.start_watermark,
                                last_id=0,
                                layer="ANALYTICS",
                                offset_val=0,
                                run_id=None,
                                last_batch_id=max_batch_id
                            )

                    task.last_batch_id = max_batch_id
                    batches_processed_round += len(refs)

                except Exception as load_err:
                    err_msg = f"Load failed for {Model.__name__}: {load_err}"
                    run_error = str(load_err)
                    run_status = "FAILED"
                    log_to_discord(err_msg, AlertLevel.ERROR)
                    if task.is_fallback and task.event_id:
                        update_fallback_event_status(db_pool, task.event_id, status="FAILED", error_message=err_msg)
                    raise

            # If no batches were ready in this cycle, check if producer is done
            if batches_processed_round == 0:
                if stop_event and stop_event.is_set():
                    # Double-check all tables before exiting
                    has_more = any(
                        get_unconsumed_raw_batch_refs(
                            pool=db_pool,
                            table_name=m.__name__,
                            endpoint=m._endpoint,
                            last_batch_id=t.last_batch_id,
                            start_watermark=t.start_watermark,
                            end_watermark=t.end_watermark,
                            full_load=m._full_load,
                            limit=1
                        )
                        for m, t in data_to_ingest.items()
                    )
                    if not has_more:
                        break

                if stop_event is not None:
                    stop_event.wait(timeout=poll_interval)
                else:
                    break

    except Exception as e:
        run_error = str(e)
        run_status = "FAILED"
        raise
    finally:
        complete_ingestion_run(db_pool, run_id, run_status, run_error)


def ingest_batches_to_postgres(
    azure_client: DataLakeServiceClient | BlobServiceClient, 
    db_pool: ConnectionPool
) -> None:
    """
    Backward-compatible one-shot batch consumption.
    Consumes all currently unconsumed raw batches in ADLS and exits.
    """
    done_event = threading.Event()
    done_event.set()
    consume_batches_to_postgres(azure_client, db_pool, stop_event=done_event, batch_limit=50)