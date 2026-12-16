"""
Backward-compatibility facade for app.backend.functions.
All implementation is modularized into auth.py, governance.py, and analytics.py.
"""

from .analytics import (
    clear_analytics_cache,
    get_genres_distribution,
    get_market_kpis,
    get_platforms_distribution,
    get_releases_timeline,
    get_top_rated_games,
    search_games_explorer,
)
from .auth import admin_required, authenticate_user, login_required
from .auth import authenticate_user as authenticate_user_hardcoded
from .governance import (
    create_fallback_event,
    get_all_checkpoints,
    get_dashboard_stats,
    get_data_quality_results,
    get_fallback_events,
    get_recent_batches,
    get_registered_tables,
    get_runs_history,
    get_schema_drifts,
    set_checkpoint_override,
)

__all__ = [
    "admin_required",
    "authenticate_user",
    "authenticate_user_hardcoded",
    "clear_analytics_cache",
    "create_fallback_event",
    "get_all_checkpoints",
    "get_dashboard_stats",
    "get_data_quality_results",
    "get_fallback_events",
    "get_genres_distribution",
    "get_market_kpis",
    "get_platforms_distribution",
    "get_recent_batches",
    "get_registered_tables",
    "get_releases_timeline",
    "get_runs_history",
    "get_schema_drifts",
    "get_top_rated_games",
    "login_required",
    "search_games_explorer",
    "set_checkpoint_override",
]
