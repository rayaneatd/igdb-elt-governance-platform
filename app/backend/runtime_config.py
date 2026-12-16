from collections.abc import Mapping

from flask import Flask

_CREDENTIAL_NAMES = (
    "ADMIN_USERNAME",
    "ADMIN_PASSWORD",
    "VIEWER_USERNAME",
    "VIEWER_PASSWORD",
)


def configure_web_app(app: Flask, environment: Mapping[str, str]) -> None:
    project_environment = environment.get("ENVIRONMENT", "").upper()
    is_production = project_environment in {"PROD", "PRODUCTION"}
    host = environment.get("FLASK_HOST", "127.0.0.1").strip().lower()
    secret_key = environment.get("FLASK_SECRET_KEY", "")

    if project_environment == "DEV" and host not in {"127.0.0.1", "localhost", "::1"}:
        raise RuntimeError(
            "The DEV dashboard must bind to loopback; use ENVIRONMENT=PROD for network hosting."
        )

    if len(secret_key.strip()) < 32 or secret_key.strip().lower().startswith("replace-"):
        raise RuntimeError(
            "FLASK_SECRET_KEY must be configured with a unique value of at least 32 characters."
        )

    credentials = {name: environment.get(name, "").strip() for name in _CREDENTIAL_NAMES}
    missing = [name for name, value in credentials.items() if not value]
    if missing:
        raise RuntimeError(
            "Dashboard credentials must be configured: " + ", ".join(missing) + "."
        )

    for name in ("ADMIN_PASSWORD", "VIEWER_PASSWORD"):
        password = credentials[name]
        if len(password) < 12 or password.lower().startswith("replace-"):
            raise RuntimeError(
                f"{name} must be a unique value of at least 12 characters."
            )

    admin_username = credentials["ADMIN_USERNAME"]
    viewer_username = credentials["VIEWER_USERNAME"]
    if admin_username.casefold() == viewer_username.casefold():
        raise RuntimeError("ADMIN_USERNAME and VIEWER_USERNAME must be different.")

    app.config.update(
        SECRET_KEY=secret_key,
        DEBUG=project_environment == "DEV",
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
        SESSION_COOKIE_SECURE=is_production,
    )
