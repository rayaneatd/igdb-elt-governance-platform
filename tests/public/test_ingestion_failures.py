import threading
import unittest
from contextlib import nullcontext
from datetime import UTC, datetime
from unittest.mock import call, patch

import polars as pl

import main
from src import handle_ingestion as ingestion
from src.database import analytics
from src.database.types import AnalyticsTask, RawBatchRef
from src.igdb.models import CompanySchema


class FakeModel:
    _endpoint = "/games"

    @classmethod
    def build_query(cls, last_update_value, offset, filters=""):
        return f"fields id; where ({filters}); offset {offset};"

    @classmethod
    def get_signature(cls):
        return "schema-signature"


class TestIngestionFailures(unittest.TestCase):
    def test_analytics_retries_sql_and_checkpoint_failures_without_duplicates(self):
        pool = object()
        batch_ref = RawBatchRef(
            batch_id=42,
            path="IGDB/companies/year=2026/month=12/day=07/100_0.json",
            cursor_value=100,
            offset_value=0,
            created_at=datetime(2026, 12, 7, tzinfo=UTC),
        )
        raw_df = pl.DataFrame(
            {
                "id": [7],
                "name": ["Studio"],
                "updated_at": [150],
            }
        )
        analytics_checkpoint = {"last_batch_id": 0, "current_watermark": 100}
        checkpoint_updates = []
        discovered_batch_ids = []
        persisted_rows = {}
        sql_load_attempts = 0
        run_statuses = []

        def get_task(_pool):
            return {
                CompanySchema: AnalyticsTask(
                    start_watermark=analytics_checkpoint["current_watermark"],
                    end_watermark=None,
                    is_fallback=False,
                    event_id=None,
                    last_batch_id=analytics_checkpoint["last_batch_id"],
                )
            }

        def get_raw_refs(*, last_batch_id, **_kwargs):
            discovered_batch_ids.append(last_batch_id)
            return [batch_ref] if last_batch_id < batch_ref.batch_id else []

        def load_sql_with_unique_key(*, df, conflict_columns, **_kwargs):
            nonlocal sql_load_attempts
            sql_load_attempts += 1
            if sql_load_attempts == 1:
                raise RuntimeError("SQL load unavailable")
            for row in df.to_dicts():
                key = tuple(row[column] for column in conflict_columns)
                persisted_rows[key] = row

        def advance_checkpoint(**kwargs):
            checkpoint_updates.append(kwargs)
            if len(checkpoint_updates) == 1:
                raise RuntimeError("analytics checkpoint unavailable")
            analytics_checkpoint["last_batch_id"] = kwargs["last_batch_id"]
            analytics_checkpoint["current_watermark"] = kwargs["current_watermark"]

        def run_consumer():
            analytics.consume_batches_to_postgres(
                azure_client=object(),
                db_pool=pool,
            )

        with (
            patch.object(analytics, "start_ingestion_run"),
            patch.object(analytics, "complete_ingestion_run") as complete_run,
            patch.object(analytics, "ensure_schema"),
            patch.object(analytics, "fallback_queue_lock", return_value=nullcontext()),
            patch.object(analytics, "prepare_fallback_queue"),
            patch.object(analytics, "_get_watermark_dict", side_effect=get_task),
            patch.object(
                analytics, "get_unconsumed_raw_batch_refs", side_effect=get_raw_refs
            ),
            patch.object(analytics, "download_and_parse_batches", return_value=raw_df),
            patch.object(analytics, "log_data_quality_results"),
            patch.object(
                analytics, "upsert_into_postgres", side_effect=load_sql_with_unique_key
            ),
            patch.object(
                analytics, "upsert_checkpoint", side_effect=advance_checkpoint
            ),
            patch.object(analytics, "upsert_fallback_checkpoint"),
            patch.object(analytics, "log_to_discord"),
        ):
            with self.assertRaisesRegex(RuntimeError, "SQL load unavailable"):
                run_consumer()
            self.assertEqual(persisted_rows, {})
            self.assertEqual(analytics_checkpoint["last_batch_id"], 0)

            with self.assertRaisesRegex(
                RuntimeError, "analytics checkpoint unavailable"
            ):
                run_consumer()
            self.assertEqual(len(persisted_rows), 1)
            self.assertEqual(analytics_checkpoint["last_batch_id"], 0)

            run_consumer()

        self.assertEqual(sql_load_attempts, 3)
        self.assertEqual(len(persisted_rows), 1)
        self.assertEqual(analytics_checkpoint["last_batch_id"], batch_ref.batch_id)
        self.assertEqual(analytics_checkpoint["current_watermark"], 150)
        self.assertEqual(discovered_batch_ids, [0, 0, 0, batch_ref.batch_id])
        self.assertEqual(
            [call_args.args[2] for call_args in complete_run.call_args_list],
            ["FAILED", "FAILED", "COMPLETED"],
        )

    def test_raw_page_is_replayed_after_checkpoint_update_failure(self):
        task = ingestion.IngestionTask(
            cursor=100,
            end_watermark=None,
            last_id=0,
            offset=0,
            is_fallback_event=False,
            event_id=None,
        )
        batch = [{"id": 1, "updated_at": 150}]
        stored_objects = {}
        checkpoint = {"current_watermark": 100, "offset_val": 0}
        checkpoint_attempts = []

        def persist_raw_page(**kwargs):
            key = (
                kwargs["Model"]._endpoint,
                kwargs["now"].date(),
                kwargs["cursor"],
                kwargs["offset"],
            )
            stored_objects[key] = kwargs["batch"]

        def advance_checkpoint(**kwargs):
            checkpoint_attempts.append(kwargs)
            if len(checkpoint_attempts) == 1:
                raise RuntimeError("checkpoint unavailable")
            checkpoint.update(
                current_watermark=kwargs["current_watermark"],
                offset_val=kwargs["offset_val"],
            )

        with (
            patch.object(ingestion.bucket, "acquire"),
            patch.object(ingestion, "datetime") as mock_datetime,
            patch.object(ingestion, "get_recent_schema_hash", return_value=None),
            patch.object(ingestion, "detect_and_log_schema_change"),
            patch.object(ingestion, "extract_igdb_data", return_value=batch),
            patch.object(
                ingestion, "_save_raw_batch", side_effect=persist_raw_page
            ) as save_raw,
            patch.object(ingestion, "log_batch") as log_batch,
            patch.object(
                ingestion, "upsert_checkpoint", side_effect=advance_checkpoint
            ),
            patch.object(
                ingestion, "upsert_fallback_checkpoint"
            ) as fallback_checkpoint,
            patch.object(ingestion, "log_to_discord"),
        ):
            mock_datetime.now.return_value = datetime(2026, 12, 7, tzinfo=UTC)

            with self.assertRaisesRegex(RuntimeError, "checkpoint unavailable"):
                ingestion._ingest_tables(
                    db_pool=object(),
                    azure_client=object(),
                    Model=FakeModel,
                    task=task,
                    run_id="run-id",
                )

            self.assertEqual(checkpoint["current_watermark"], 100)
            self.assertEqual(checkpoint["offset_val"], 0)
            fallback_checkpoint.assert_not_called()

            ingestion._ingest_tables(
                db_pool=object(),
                azure_client=object(),
                Model=FakeModel,
                task=task,
                run_id="retry-run-id",
            )

        self.assertEqual(save_raw.call_count, 2)
        self.assertEqual(len(stored_objects), 1)
        self.assertEqual(next(iter(stored_objects.values())), batch)
        self.assertEqual(checkpoint["current_watermark"], 150)
        self.assertEqual(checkpoint["offset_val"], 0)
        self.assertEqual(len(checkpoint_attempts), 2)
        self.assertEqual(fallback_checkpoint.call_count, 1)
        self.assertEqual(
            [entry.kwargs["status"] for entry in log_batch.call_args_list],
            ["SUCCESS", "SUCCESS"],
        )

    def test_empty_api_response_is_not_logged_as_a_raw_batch(self):
        task = ingestion.IngestionTask(
            cursor=100,
            end_watermark=None,
            last_id=0,
            offset=0,
            is_fallback_event=False,
            event_id=None,
        )
        with (
            patch.object(ingestion.bucket, "acquire"),
            patch.object(ingestion, "get_recent_schema_hash", return_value=None),
            patch.object(ingestion, "detect_and_log_schema_change"),
            patch.object(ingestion, "extract_igdb_data", return_value=[]),
            patch.object(ingestion, "_save_raw_batch") as save_raw_batch,
            patch.object(ingestion, "log_batch") as log_batch,
            patch.object(ingestion, "upsert_checkpoint"),
            patch.object(ingestion, "upsert_fallback_checkpoint"),
        ):
            ingestion._ingest_tables(
                db_pool=object(),
                azure_client=object(),
                Model=FakeModel,
                task=task,
                run_id="run-id",
            )

        self.assertEqual(log_batch.call_args.kwargs["status"], "EMPTY")
        save_raw_batch.assert_not_called()

    def test_raw_replay_query_is_bounded_by_both_watermarks(self):
        task = ingestion.IngestionTask(
            cursor=100,
            end_watermark=200,
            last_id=0,
            offset=0,
            is_fallback_event=True,
            event_id="event-id",
        )
        with (
            patch.object(ingestion.bucket, "acquire"),
            patch.object(ingestion, "get_recent_schema_hash", return_value=None),
            patch.object(ingestion, "detect_and_log_schema_change"),
            patch.object(ingestion, "extract_igdb_data", return_value=[]) as extract,
            patch.object(ingestion, "_save_raw_batch"),
            patch.object(ingestion, "log_batch"),
            patch.object(ingestion, "upsert_checkpoint"),
            patch.object(ingestion, "upsert_fallback_checkpoint"),
            patch.object(ingestion, "update_fallback_event_status"),
        ):
            ingestion._ingest_tables(
                db_pool=object(),
                azure_client=object(),
                Model=CompanySchema,
                task=task,
                run_id="run-id",
            )

        query = extract.call_args.kwargs["query"]
        self.assertIn("updated_at >= 100", query)
        self.assertIn("updated_at <= 200", query)

    def test_storage_failure_is_not_logged_as_successful_raw_batch(self):
        task = ingestion.IngestionTask(
            cursor=100,
            end_watermark=None,
            last_id=0,
            offset=0,
            is_fallback_event=False,
            event_id=None,
        )
        with (
            patch.object(ingestion.bucket, "acquire"),
            patch.object(ingestion, "get_recent_schema_hash", return_value=None),
            patch.object(ingestion, "detect_and_log_schema_change"),
            patch.object(
                ingestion,
                "extract_igdb_data",
                return_value=[{"id": 1, "updated_at": 150}],
            ),
            patch.object(
                ingestion,
                "_save_raw_batch",
                side_effect=OSError("storage unavailable"),
            ),
            patch.object(ingestion, "log_batch") as log_batch,
            patch.object(ingestion, "upsert_checkpoint") as upsert_checkpoint,
            patch.object(
                ingestion, "upsert_fallback_checkpoint"
            ) as upsert_fallback_checkpoint,
            patch.object(ingestion, "log_to_discord"),
        ):
            with self.assertRaisesRegex(OSError, "storage unavailable"):
                ingestion._ingest_tables(
                    db_pool=object(),
                    azure_client=object(),
                    Model=FakeModel,
                    task=task,
                    run_id="run-id",
                )

        self.assertEqual(log_batch.call_args.kwargs["status"], "FAILED")
        self.assertEqual(
            log_batch.call_args.kwargs["error_message"],
            "storage unavailable",
        )
        upsert_checkpoint.assert_not_called()
        upsert_fallback_checkpoint.assert_not_called()

    def test_table_failure_is_reraised_and_fallback_is_failed(self):
        task = ingestion.IngestionTask(
            cursor=100,
            end_watermark=200,
            last_id=0,
            offset=0,
            is_fallback_event=True,
            event_id="event-id",
        )
        pool = object()
        with (
            patch.object(ingestion.bucket, "acquire"),
            patch.object(ingestion, "get_recent_schema_hash", return_value=None),
            patch.object(ingestion, "detect_and_log_schema_change"),
            patch.object(
                ingestion,
                "extract_igdb_data",
                side_effect=RuntimeError("IGDB unavailable"),
            ),
            patch.object(ingestion, "log_batch"),
            patch.object(ingestion, "update_fallback_event_status") as update_status,
            patch.object(
                ingestion,
                "log_to_discord",
                side_effect=RuntimeError("Discord unavailable"),
            ),
            self.assertRaisesRegex(RuntimeError, "IGDB unavailable") as raised,
        ):
            ingestion._ingest_tables(
                db_pool=pool,
                azure_client=object(),
                Model=FakeModel,
                task=task,
                run_id="run-id",
            )

        self.assertIn("Discord unavailable", raised.exception.__notes__[0])
        self.assertEqual(
            update_status.call_args_list,
            [
                call(pool, "event-id", status="IN_PROGRESS"),
                call(
                    pool,
                    "event-id",
                    status="FAILED",
                    error_message="IGDB unavailable",
                ),
            ],
        )

    def test_run_is_marked_failed_and_error_is_reraised(self):
        task = ingestion.IngestionTask(
            cursor=100,
            end_watermark=None,
            last_id=0,
            offset=0,
            is_fallback_event=False,
            event_id=None,
        )
        pool = object()
        with (
            patch.object(ingestion, "fallback_queue_lock", return_value=nullcontext()),
            patch.object(ingestion, "prepare_fallback_queue"),
            patch.object(ingestion, "start_ingestion_run"),
            patch.object(
                ingestion,
                "_construct_tables_dict",
                return_value={FakeModel: task},
            ),
            patch.object(
                ingestion,
                "_ingest_tables",
                side_effect=RuntimeError("table failed"),
            ),
            patch.object(ingestion, "complete_ingestion_run") as complete_run,
            patch.object(ingestion, "log_to_discord"),
        ):
            with self.assertRaisesRegex(RuntimeError, "table failed"):
                ingestion.do_ingestion(azure_client=object(), db_pool=pool)

        complete_run.assert_called_once()
        self.assertEqual(complete_run.call_args.args[0], pool)
        self.assertEqual(complete_run.call_args.args[2], "FAILED")
        self.assertEqual(complete_run.call_args.args[3], "table failed")

    def test_raw_worker_propagates_error_and_signals_completion(self):
        finished_event = threading.Event()
        with patch.object(main, "do_ingestion", side_effect=RuntimeError("raw failed")):
            with self.assertRaisesRegex(RuntimeError, "raw failed"):
                main._run_raw_worker(object(), object(), finished_event)

        self.assertTrue(finished_event.is_set())


if __name__ == "__main__":
    unittest.main()
