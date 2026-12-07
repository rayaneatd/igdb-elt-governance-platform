import unittest
from unittest.mock import patch

from src.database import analytics
from src.database.types import FallbackEvent
from src import handle_ingestion as ingestion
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


if __name__ == "__main__":
    unittest.main()
