import os
import unittest
import uuid
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch

import polars as pl

from app.backend.governance import get_data_quality_results
from src.config import (
    DEV_POSTGRES_HOST,
    IS_DEV,
    IS_PROD,
)
from src.database import analytics
from src.database.auth import init_database_engine
from src.database.core import execute_sql_from_file, execute_sql_from_string
from src.database.fallback import (
    fallback_queue_lock,
    get_pending_fallback_events,
    prepare_fallback_queue,
)
from src.database.logs import get_unconsumed_raw_batch_refs
from src.database.types import AnalyticsTask, RawBatchRef
from src.igdb.models import CompanySchema, GameSchema

POSTGRES_INTEGRATION_ENABLED = (
    os.getenv("RUN_POSTGRES_INTEGRATION_TESTS", "").lower() == "1"
)


@unittest.skipUnless(
    POSTGRES_INTEGRATION_ENABLED,
    "Set RUN_POSTGRES_INTEGRATION_TESTS=1 to run against local PostgreSQL.",
)
class TestPostgresAnalyticsRecovery(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        if (
            not IS_DEV
            or IS_PROD
            or DEV_POSTGRES_HOST.lower() not in {"localhost", "127.0.0.1", "::1"}
        ):
            raise RuntimeError(
                "PostgreSQL integration tests are restricted to local DEV databases."
            )

        cls.pool = init_database_engine()
        if cls.pool is None:
            raise RuntimeError("Could not initialize the local DEV PostgreSQL pool.")
        cls.pool.wait(timeout=5)
        schema_path = (
            Path(__file__).resolve().parents[2]
            / "src"
            / "database"
            / "models"
            / "log_schemas.sql"
        )
        execute_sql_from_file(cls.pool, str(schema_path))

    @classmethod
    def tearDownClass(cls):
        if cls.pool is not None:
            cls.pool.close()

    def setUp(self):
        suffix = uuid.uuid4().hex[:12]
        self.table_name = f"it_company_{suffix}"
        self.model = type(
            f"IntegrationCompanySchema_{suffix}",
            (CompanySchema,),
            {"get_table_name": classmethod(lambda model_cls: self.table_name)},
        )
        self.quality_table_names = [self.model.__name__]
        self.batch_ref = RawBatchRef(
            batch_id=9_000_000_000,
            path="integration/company.json",
            cursor_value=100,
            offset_value=0,
            created_at=datetime.now(UTC),
        )
        self.raw_df = pl.DataFrame(
            {
                "id": [7],
                "name": ["Integration test studio"],
                "updated_at": [150],
            }
        )

        with self.pool.connection() as conn:
            checkpoint_table_exists = conn.execute(
                "SELECT to_regclass('logs.ingestion_checkpoints') IS NOT NULL"
            ).fetchone()[0]
            if not checkpoint_table_exists:
                self.skipTest(
                    "Apply the project log schema before running PostgreSQL integration tests."
                )

        execute_sql_from_string(self.pool, self.model.build_pg_query())

    def tearDown(self):
        with self.pool.connection() as conn:
            for quality_table_name in self.quality_table_names:
                run_ids = conn.execute(
                    """
                    SELECT DISTINCT run_id
                    FROM logs.data_quality_results
                    WHERE table_name = %s
                    """,
                    (quality_table_name,),
                ).fetchall()
                conn.execute(
                    "DELETE FROM logs.data_quality_results WHERE table_name = %s",
                    (quality_table_name,),
                )
                for (run_id,) in run_ids:
                    conn.execute(
                        "DELETE FROM logs.ingestion_runs WHERE run_id = %s",
                        (run_id,),
                    )
            conn.execute(
                """
                DELETE FROM logs.ingestion_checkpoints
                WHERE table_name = %s AND layer = 'ANALYTICS'
                """,
                (self.model.__name__,),
            )
        execute_sql_from_string(
            self.pool,
            f'DROP TABLE IF EXISTS public."{self.table_name}" CASCADE',
        )

    def _create_ingestion_run(self):
        run_id = str(uuid.uuid4())
        with self.pool.connection() as conn:
            conn.execute(
                """
                INSERT INTO logs.ingestion_runs (run_id, layer, status)
                VALUES (%s, 'ANALYTICS', 'RUNNING')
                """,
                (run_id,),
            )
        return run_id

    def _read_checkpoint(self):
        with self.pool.connection() as conn:
            return conn.execute(
                """
                SELECT last_batch_id, current_watermark
                FROM logs.ingestion_checkpoints
                WHERE table_name = %s AND layer = 'ANALYTICS'
                """,
                (self.model.__name__,),
            ).fetchone()

    def _read_target_rows(self):
        with self.pool.connection() as conn:
            return conn.execute(
                f'SELECT id, name FROM public."{self.table_name}"'
            ).fetchall()

    def _read_target_count(self):
        with self.pool.connection() as conn:
            return conn.execute(
                f'SELECT count(*) FROM public."{self.table_name}"'
            ).fetchone()[0]

    def test_fallback_queue_orders_events_and_blocks_failed_head(self):
        suffix = uuid.uuid4().hex[:12]
        table_name = f"IntegrationQueue_{suffix}"
        oldest_id = str(uuid.uuid4())
        newest_id = str(uuid.uuid4())
        created_at = datetime.now(UTC)

        try:
            with self.pool.connection() as conn, conn.cursor() as cur:
                cur.executemany(
                    """
                        INSERT INTO logs.fallback_events
                            (event_id, table_name, layer, start_watermark,
                             end_watermark, status, created_at)
                        VALUES (%s, %s, 'RAW', %s, %s, 'PENDING', %s)
                        """,
                    [
                        (oldest_id, table_name, 100, 200, created_at),
                        (newest_id, table_name, 200, 300, created_at),
                    ],
                )

            events = [
                event
                for event in get_pending_fallback_events(self.pool, "RAW")
                if event.table_name == table_name
            ]
            self.assertEqual(
                [event.event_id for event in events],
                sorted([oldest_id, newest_id]),
            )

            with self.pool.connection() as conn:
                conn.execute(
                    "UPDATE logs.fallback_events SET status = 'FAILED' WHERE event_id = %s",
                    (events[0].event_id,),
                )
            with self.assertRaisesRegex(RuntimeError, "blocked by failed event"):
                prepare_fallback_queue(self.pool, "RAW")
        finally:
            with self.pool.connection() as conn:
                conn.execute(
                    """
                    DELETE FROM logs.fallback_events
                    WHERE event_id = %s::uuid OR event_id = %s::uuid
                    """,
                    (oldest_id, newest_id),
                )

    def test_fallback_queue_lock_serializes_workers(self):
        lock_name = "fallback-queue:RAW"
        with fallback_queue_lock(self.pool, "RAW"):
            with self.pool.connection() as conn:
                acquired = conn.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                    (lock_name,),
                ).fetchone()[0]
                self.assertFalse(acquired)

        with self.pool.connection() as conn:
            acquired = conn.execute(
                "SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                (lock_name,),
            ).fetchone()[0]
            try:
                self.assertTrue(acquired)
            finally:
                if acquired:
                    conn.execute(
                        "SELECT pg_advisory_unlock(hashtextextended(%s, 0))",
                        (lock_name,),
                    )

    def test_analytics_replay_includes_raw_batches_at_start_watermark(self):
        table_name = f"IntegrationReplayRange_{uuid.uuid4().hex[:12]}"
        run_id = str(uuid.uuid4())
        start_watermark = 100
        end_watermark = 200

        try:
            with self.pool.connection() as conn:
                conn.execute(
                    """
                    INSERT INTO logs.ingestion_runs (run_id, layer, status)
                    VALUES (%s, 'RAW', 'COMPLETED')
                    """,
                    (run_id,),
                )
                with conn.cursor() as cur:
                    cur.executemany(
                        """
                        INSERT INTO logs.batch_logs
                            (run_id, table_name, layer, status, cursor_value,
                             offset_value, records_count, duration_ms)
                        VALUES (%s, %s, 'RAW', %s, %s, %s, 1, 1)
                        """,
                        [
                            (run_id, table_name, "SUCCESS", 99, 0),
                            (run_id, table_name, "SUCCESS", 100, 0),
                            (run_id, table_name, "SUCCESS", 100, 500),
                            (run_id, table_name, "SUCCESS", 200, 0),
                            (run_id, table_name, "SUCCESS", 201, 0),
                            (run_id, table_name, "FAILED", 100, 1000),
                        ],
                    )

            first_page = get_unconsumed_raw_batch_refs(
                pool=self.pool,
                table_name=table_name,
                endpoint="/integration_replay",
                start_watermark=start_watermark,
                end_watermark=end_watermark,
                limit=2,
            )
            second_page = get_unconsumed_raw_batch_refs(
                pool=self.pool,
                table_name=table_name,
                endpoint="/integration_replay",
                start_watermark=start_watermark,
                end_watermark=end_watermark,
                last_batch_id=first_page[-1].batch_id,
                limit=2,
            )

            self.assertEqual(
                [(ref.cursor_value, ref.offset_value) for ref in first_page],
                [(100, 0), (100, 500)],
            )
            self.assertEqual(
                [(ref.cursor_value, ref.offset_value) for ref in second_page],
                [(200, 0)],
            )
        finally:
            with self.pool.connection() as conn:
                conn.execute("DELETE FROM logs.batch_logs WHERE run_id = %s", (run_id,))
                conn.execute(
                    "DELETE FROM logs.ingestion_runs WHERE run_id = %s", (run_id,)
                )

    def test_data_quality_results_are_persisted_and_duplicates_are_reported(self):
        run_id = self._create_ingestion_run()
        raw_df = pl.DataFrame(
            {
                "id": [7, 7],
                "name": ["Older value", "Latest value"],
                "updated_at": [100, 150],
            }
        )

        analytics.load_table_dataframe_to_postgres(
            db_pool=self.pool,
            Model=self.model,
            task=AnalyticsTask(
                start_watermark=100,
                end_watermark=None,
                is_fallback=False,
                event_id=None,
                last_batch_id=0,
            ),
            raw_df=raw_df,
            run_id=run_id,
            max_batch_id=self.batch_ref.batch_id,
        )

        with self.pool.connection() as conn:
            results = conn.execute(
                """
                SELECT check_name, status, records_count, affected_rows
                FROM logs.data_quality_results
                WHERE run_id = %s
                ORDER BY check_name
                """,
                (run_id,),
            ).fetchall()
        self.assertEqual(
            results,
            [
                ("duplicate_ids", "WARNING", 2, 1),
                ("id_not_null", "PASSED", 2, 0),
                ("updated_at_unix_seconds", "PASSED", 2, 0),
            ],
        )
        dashboard_results = [
            result
            for result in get_data_quality_results(self.pool, limit=100)
            if str(result["run_id"]) == run_id
        ]
        self.assertEqual(len(dashboard_results), 3)
        self.assertEqual(self._read_target_rows(), [(7, "Latest value")])

    def test_failed_data_quality_results_are_persisted_and_block_loading(self):
        run_id = self._create_ingestion_run()
        invalid_df = pl.DataFrame(
            {
                "id": [7, None],
                "name": ["Valid row", "Invalid row"],
                "updated_at": [150, None],
            }
        )

        with patch.object(analytics, "log_to_discord"):
            with self.assertRaisesRegex(ValueError, "DQ checks failed"):
                analytics.load_table_dataframe_to_postgres(
                    db_pool=self.pool,
                    Model=self.model,
                    task=AnalyticsTask(
                        start_watermark=100,
                        end_watermark=None,
                        is_fallback=False,
                        event_id=None,
                        last_batch_id=0,
                    ),
                    raw_df=invalid_df,
                    run_id=run_id,
                    max_batch_id=self.batch_ref.batch_id,
                )

        with self.pool.connection() as conn:
            results = conn.execute(
                """
                SELECT check_name, status, affected_rows
                FROM logs.data_quality_results
                WHERE run_id = %s
                ORDER BY check_name
                """,
                (run_id,),
            ).fetchall()
        self.assertEqual(
            results,
            [
                ("duplicate_ids", "PASSED", 0),
                ("id_not_null", "FAILED", 1),
                ("updated_at_unix_seconds", "FAILED", 1),
            ],
        )
        self.assertEqual(self._read_target_count(), 0)
        self.assertIsNone(self._read_checkpoint())

    def test_analytics_replay_loads_pages_before_completing_event(self):
        event_id = str(uuid.uuid4())
        task = AnalyticsTask(
            start_watermark=100,
            end_watermark=200,
            is_fallback=True,
            event_id=event_id,
            last_batch_id=0,
        )
        ref_queries = []

        with self.pool.connection() as conn:
            conn.execute(
                """
                INSERT INTO logs.fallback_events
                    (event_id, table_name, layer, start_watermark,
                     end_watermark, status)
                VALUES (%s, %s, 'ANALYTICS', 100, 200, 'PENDING')
                """,
                (event_id, self.model.__name__),
            )

        def find_refs(*, last_batch_id, end_watermark, **_kwargs):
            ref_queries.append((last_batch_id, end_watermark))
            if end_watermark is None:
                return []
            if last_batch_id == 0:
                return [self.batch_ref]
            if last_batch_id == self.batch_ref.batch_id:
                return []
            raise AssertionError(f"Unexpected replay batch cursor: {last_batch_id}")

        try:
            with (
                patch.object(analytics, "ensure_schema"),
                patch.object(
                    analytics, "_get_watermark_dict", return_value={self.model: task}
                ),
                patch.object(
                    analytics, "get_unconsumed_raw_batch_refs", side_effect=find_refs
                ),
                patch.object(
                    analytics, "download_and_parse_batches", return_value=self.raw_df
                ),
                patch.object(analytics, "log_to_discord"),
            ):
                analytics.consume_batches_to_postgres(
                    azure_client=object(),
                    db_pool=self.pool,
                )

            with self.pool.connection() as conn:
                event = conn.execute(
                    """
                    SELECT status, records_processed
                    FROM logs.fallback_events
                    WHERE event_id = %s
                    """,
                    (event_id,),
                ).fetchone()

            self.assertEqual(event, ("COMPLETED", 1))
            self.assertEqual(self._read_target_rows(), [(7, "Integration test studio")])
            self.assertIsNone(self._read_checkpoint())
            self.assertEqual(
                ref_queries,
                [(0, 200), (self.batch_ref.batch_id, 200)],
            )
        finally:
            with self.pool.connection() as conn:
                conn.execute(
                    "DELETE FROM logs.fallback_events WHERE event_id = %s",
                    (event_id,),
                )

    def _run_consumer(self):
        checkpoint = self._read_checkpoint()
        task = AnalyticsTask(
            start_watermark=checkpoint[1] if checkpoint else 100,
            end_watermark=None,
            is_fallback=False,
            event_id=None,
            last_batch_id=checkpoint[0] if checkpoint else 0,
        )

        with (
            patch.object(analytics, "ensure_schema"),
            patch.object(
                analytics, "_get_watermark_dict", return_value={self.model: task}
            ),
            patch.object(
                analytics,
                "get_unconsumed_raw_batch_refs",
                side_effect=lambda **kwargs: (
                    [self.batch_ref]
                    if kwargs["last_batch_id"] < self.batch_ref.batch_id
                    else []
                ),
            ),
            patch.object(
                analytics,
                "download_and_parse_batches",
                return_value=self.raw_df,
            ),
            patch.object(analytics, "log_to_discord"),
        ):
            analytics.consume_batches_to_postgres(
                azure_client=object(),
                db_pool=self.pool,
            )

    def test_sql_and_checkpoint_failures_retry_against_postgres(self):
        real_execute_sql = analytics.execute_sql_from_string

        def fail_target_upsert_once(*, query, **kwargs):
            if f"INSERT INTO public.{self.table_name}" in query:
                raise RuntimeError("injected SQL upsert failure")
            return real_execute_sql(query=query, **kwargs)

        with (
            patch.object(
                analytics,
                "execute_sql_from_string",
                side_effect=fail_target_upsert_once,
            ),
            self.assertRaisesRegex(RuntimeError, "injected SQL upsert failure"),
        ):
            self._run_consumer()

        self.assertEqual(self._read_target_rows(), [])
        self.assertIsNone(self._read_checkpoint())

        with (
            patch.object(
                analytics,
                "upsert_checkpoint",
                side_effect=RuntimeError("injected checkpoint failure"),
            ),
            self.assertRaisesRegex(RuntimeError, "injected checkpoint failure"),
        ):
            self._run_consumer()

        self.assertEqual(self._read_target_rows(), [(7, "Integration test studio")])
        self.assertIsNone(self._read_checkpoint())

        self._run_consumer()

        self.assertEqual(self._read_target_rows(), [(7, "Integration test studio")])
        self.assertEqual(
            self._read_checkpoint(),
            (self.batch_ref.batch_id, 150),
        )

    def test_scd2_batch_retry_after_checkpoint_failure_does_not_duplicate_version(self):
        original_state = (
            self.table_name,
            self.model,
            self.batch_ref,
            self.raw_df,
        )
        suffix = uuid.uuid4().hex[:12]
        self.table_name = f"it_games_{suffix}_scd2"
        self.model = type(
            f"IntegrationGameSchema_{suffix}",
            (GameSchema,),
            {
                "_endpoint": f"/it_games_{suffix}",
                "_index_at": (),
            },
        )
        self.quality_table_names.append(self.model.__name__)
        self.batch_ref = RawBatchRef(
            batch_id=9_000_000_001,
            path="integration/game.json",
            cursor_value=100,
            offset_value=0,
            created_at=datetime.now(UTC),
        )
        self.raw_df = pl.DataFrame(
            {
                "id": [17],
                "name": ["Integration test game"],
                "updated_at": [150],
                "genres": [[4, 8]],
            }
        )

        try:
            execute_sql_from_string(self.pool, self.model.build_pg_query())

            with (
                patch.object(
                    analytics,
                    "upsert_checkpoint",
                    side_effect=RuntimeError("injected checkpoint failure"),
                ),
                self.assertRaisesRegex(RuntimeError, "injected checkpoint failure"),
            ):
                self._run_consumer()

            self.assertEqual(self._read_target_count(), 1)
            self.assertIsNone(self._read_checkpoint())

            self._run_consumer()

            self.assertEqual(self._read_target_count(), 1)
            self.assertEqual(
                self._read_checkpoint(),
                (self.batch_ref.batch_id, 150),
            )

            updated_raw_df = pl.DataFrame(
                {
                    "id": [17],
                    "name": ["Updated integration test game"],
                    "updated_at": [200],
                    "genres": [[4, 8]],
                }
            )
            run_id = self._create_ingestion_run()
            analytics.load_table_dataframe_to_postgres(
                db_pool=self.pool,
                Model=self.model,
                task=AnalyticsTask(
                    start_watermark=150,
                    end_watermark=None,
                    is_fallback=False,
                    event_id=None,
                    last_batch_id=self.batch_ref.batch_id,
                ),
                raw_df=updated_raw_df,
                run_id=run_id,
                max_batch_id=self.batch_ref.batch_id + 1,
            )

            with self.pool.connection() as conn:
                versions = conn.execute(
                    f"""
                    SELECT name, _is_current, _valid_from, _valid_to
                    FROM public."{self.table_name}"
                    WHERE id = 17
                    ORDER BY _valid_from
                    """
                ).fetchall()
            self.assertEqual(len(versions), 2)
            self.assertEqual(
                [(row[0], row[1]) for row in versions],
                [
                    ("Integration test game", False),
                    ("Updated integration test game", True),
                ],
            )
            self.assertEqual(versions[0][3], versions[1][2])
        finally:
            with self.pool.connection() as conn:
                conn.execute(
                    """
                    DELETE FROM logs.ingestion_checkpoints
                    WHERE table_name = %s AND layer = 'ANALYTICS'
                    """,
                    (self.model.__name__,),
                )
            execute_sql_from_string(
                self.pool,
                f'DROP TABLE IF EXISTS public."{self.table_name}" CASCADE',
            )
            (
                self.table_name,
                self.model,
                self.batch_ref,
                self.raw_df,
            ) = original_state


if __name__ == "__main__":
    unittest.main()
