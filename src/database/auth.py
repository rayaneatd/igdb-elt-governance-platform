from psycopg import Error as PsycopgError
from psycopg_pool import ConnectionPool

from src.config import (
    DEV_POSTGRES_DB,
    DEV_POSTGRES_HOST,
    DEV_POSTGRES_PASSWORD,
    DEV_POSTGRES_PORT,
    # dev postgres credentials
    DEV_POSTGRES_USER,
    # project env helpers
    IS_DEV,
    IS_PROD,
    PROD_POSTGRES_DB,
    PROD_POSTGRES_HOST,
    PROD_POSTGRES_PASSWORD,
    PROD_POSTGRES_PORT,
    # prod postgres credentials
    PROD_POSTGRES_USER,
)
from src.utils.alerting import AlertLevel, log_to_discord


# initialize database engine
def init_database_engine() -> ConnectionPool | None:
    """
    Create and return a Postgres connection pool based on environment.

    Returns:
        ConnectionPool configured for DEV or PROD, or None if initialization fails.

    Raises:
        ValueError: If neither IS_DEV nor IS_PROD is set. This prevents
            silently falling back to production.
    """

    try:
        pool: ConnectionPool | None = None

        if IS_DEV:
            pool = ConnectionPool(
                kwargs={
                    "host": DEV_POSTGRES_HOST,
                    "port": DEV_POSTGRES_PORT,
                    "dbname": DEV_POSTGRES_DB,
                    "user": DEV_POSTGRES_USER,
                    "password": DEV_POSTGRES_PASSWORD,
                    "autocommit": False,
                },
                min_size=1,
                max_size=10,
                timeout=30,
            )
        elif IS_PROD:
            pool = ConnectionPool(
                kwargs={
                    "host": PROD_POSTGRES_HOST,
                    "port": PROD_POSTGRES_PORT,
                    "dbname": PROD_POSTGRES_DB,
                    "user": PROD_POSTGRES_USER,
                    "password": PROD_POSTGRES_PASSWORD,
                    "autocommit": False,
                },
                min_size=1,
                max_size=10,
                timeout=30,
            )
        else:
            raise ValueError("Invalid environment")

        return pool
    except PsycopgError as e:
        log_to_discord(f"Error: {e}", level=AlertLevel.ERROR)
        return None
