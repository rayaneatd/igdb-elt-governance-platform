import unittest

from psycopg import OperationalError

from app.backend.dashboard import clear_analytics_cache, get_lookup_maps


class FailedConnectionPool:
    def connection(self):
        raise OperationalError("database unavailable")


class TestDashboardFailures(unittest.TestCase):
    def setUp(self):
        clear_analytics_cache()

    def test_lookup_failure_is_logged_and_returns_empty_maps(self):
        with self.assertLogs("app.backend.dashboard", level="ERROR") as captured:
            maps = get_lookup_maps(FailedConnectionPool())

        self.assertEqual(maps, ({}, {}))
        self.assertIn("Failed to load genre and platform lookup maps", captured.output[0])


if __name__ == "__main__":
    unittest.main()
