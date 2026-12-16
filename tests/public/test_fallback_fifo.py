import unittest
from contextlib import nullcontext
from datetime import UTC, datetime
from unittest.mock import ANY, patch

import polars as pl

from src import handle_ingestion as ingestion
from src.database import analytics
from src.database.types import (
    AnalyticsTask,
    FallbackEvent,
    RawBatchRef,
    TableCheckpoint,
)
from src.igdb.models import CompanySchema


class _SingleModelBase:
    @classmethod
    def __subclasses__(cls):
        return [CompanySchema]


class TestFallbackFifo(unittest.TestCase):
    def setUp(self):
        self.events = [
            FallbackEvent(
                event_id="oldest-event",
                table_name=CompanySchema.__name__,
                layer="RAW",
                start_watermark=100,
                end_watermark=200,
                status="PENDING",
            ),
            FallbackEvent(
                event_id="newest-event",
                table_name=CompanySchema.__name__,
                layer="RAW",
                start_watermark=200,
                end_watermark=300,
                status="PENDING",
            ),
        ]

    def test_raw_selects_oldest_pending_event_for_table(self):
        with (
            patch.object(ingestion, "BaseIGDBSchema", _SingleModelBase),
            patch.object(
                ingestion, "get_pending_fallback_events", return_value=self.events
            ),
            patch.object(ingestion, "get_checkpoints", return_value={}),
        ):
            tasks = ingestion._construct_tables_dict(object())

        self.assertEqual(tasks[CompanySchema].event_id, "oldest-event")
        self.assertEqual(tasks[CompanySchema].cursor, 100)

    def test_analytics_selects_oldest_pending_event_for_table(self):
        with (
            patch.object(analytics, "BaseIGDBSchema", _SingleModelBase),
            patch.object(
                analytics, "get_pending_fallback_events", return_value=self.events
            ),
            patch.object(analytics, "get_checkpoints", return_value={}),
        ):
            tasks = analytics._get_watermark_dict(object())

        self.assertEqual(tasks[CompanySchema].event_id, "oldest-event")
        self.assertEqual(tasks[CompanySchema].start_watermark, 100)

    def test_analytics_replay_pages_batches_then_completes(self):
        task = AnalyticsTask(
            start_watermark=100,
            end_watermark=200,
            is_fallback=True,
            event_id="replay-event",
            last_batch_id=0,
        )
        refs = [
            RawBatchRef(
                batch_id=batch_id,
                path=f"IGDB/companies/{batch_id}.json",
                cursor_value=100,
                offset_value=offset,
                created_at=datetime(2026, 12, 7, tzinfo=UTC),
            )
            for batch_id, offset in ((501, 0), (502, 500))
        ]
        ref_queries = []
        loaded_batch_ids = []
        checkpoint = TableCheckpoint(
            table_name=CompanySchema.__name__,
            current_watermark=300,
            fallback_watermark=0,
            last_id=0,
            offset_val=0,
            is_override_active=False,
            last_batch_id=450,
        )

        def find_refs(*, last_batch_id, end_watermark, **_kwargs):
            ref_queries.append((last_batch_id, end_watermark))
            if end_watermark is None or last_batch_id >= refs[-1].batch_id:
                return []
            return [next(ref for ref in refs if ref.batch_id > last_batch_id)]

        with (
            patch.object(analytics, "fallback_queue_lock", return_value=nullcontext()),
            patch.object(analytics, "prepare_fallback_queue"),
            patch.object(analytics, "start_ingestion_run"),
            patch.object(analytics, "complete_ingestion_run"),
            patch.object(analytics, "ensure_schema"),
            patch.object(
                analytics, "_get_watermark_dict", return_value={CompanySchema: task}
            ),
            patch.object(
                analytics, "get_unconsumed_raw_batch_refs", side_effect=find_refs
            ),
            patch.object(
                analytics,
                "download_and_parse_batches",
                return_value=pl.DataFrame(
                    {"id": [1], "name": ["Studio"], "updated_at": [150]}
                ),
            ),
            patch.object(
                analytics,
                "load_table_dataframe_to_postgres",
                side_effect=lambda **kwargs: (
                    loaded_batch_ids.append(kwargs["max_batch_id"]) or 1
                ),
            ),
            patch.object(
                analytics,
                "get_checkpoints",
                return_value={CompanySchema.__name__: checkpoint},
            ),
            patch.object(analytics, "update_fallback_event_status") as update_status,
            patch.object(analytics, "log_to_discord"),
        ):
            analytics.consume_batches_to_postgres(object(), object())

        self.assertEqual(loaded_batch_ids, [501, 502])
        self.assertEqual(ref_queries, [(0, 200), (501, 200), (502, 200)])
        update_status.assert_called_once_with(
            ANY,
            "replay-event",
            status="COMPLETED",
        )
        self.assertFalse(task.is_fallback)
        self.assertIsNone(task.event_id)
        self.assertEqual(task.start_watermark, 300)
        self.assertEqual(task.last_batch_id, 450)


if __name__ == "__main__":
    unittest.main()
