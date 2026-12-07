import threading
import unittest
from unittest.mock import call, patch

import main
from src import handle_ingestion as ingestion


class FakeModel:
    _endpoint = "/games"

    @classmethod
    def build_query(cls, last_update_value, offset):
        return "fields id;"

    @classmethod
    def get_signature(cls):
        return "schema-signature"


class TestIngestionFailures(unittest.TestCase):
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
            patch.object(ingestion, "upsert_fallback_checkpoint") as upsert_fallback_checkpoint,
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
        ):
            with self.assertRaisesRegex(RuntimeError, "IGDB unavailable") as raised:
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
