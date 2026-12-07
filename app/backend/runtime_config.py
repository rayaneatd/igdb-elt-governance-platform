from collections.abc import Mapping

from flask import Flask

_DEVELOPMENT_SECRET_KEY = "aero_governance_secret_key_2026_igdb"
_DEVELOPMENT_CREDENTIALS = {
    "ADMIN_USERNAME": "admin",
    "ADMIN_PASSWORD": "admin123",
    "VIEWER_USERNAME": "visitor",
    "VIEWER_PASSWORD": "visitor123",
}


def configure_web_app(app: Flask, environment: Mapping[str, str]) -> None:
    project_environment = environment.get("ENVIRONMENT", "").upper()
    is_production = project_environment in {"PROD", "PRODUCTION"}
    secret_key = environment.get("FLASK_SECRET_KEY", "")

    if is_production:
        if len(secret_key.strip()) < 32 or secret_key == _DEVELOPMENT_SECRET_KEY:
            raise RuntimeError(
                "Production requires a unique FLASK_SECRET_KEY of at least 32 characters."
            )

        credentials = {
            name: environment.get(name, "")
            for name in (
                "ADMIN_USERNAME",
                "ADMIN_PASSWORD",
                "VIEWER_USERNAME",
                "VIEWER_PASSWORD",
            )
        }
        missing = [name for name, value in credentials.items() if not value.strip()]
        if missing:
            raise RuntimeError(
                "Production requires configured dashboard credentials: "
                + ", ".join(missing)
                + "."
            )

        for name in ("ADMIN_PASSWORD", "VIEWER_PASSWORD"):
            password = credentials[name]
            if (
                password == _DEVELOPMENT_CREDENTIALS[name]
                or len(password.strip()) < 12
            ):
                raise RuntimeError(
                    f"Production {name} must not use a development default "
                    "and must be at least 12 characters."
                )

        admin_username = credentials["ADMIN_USERNAME"].strip()
        viewer_username = credentials["VIEWER_USERNAME"].strip()
        if admin_username.casefold() == viewer_username.casefold():
            raise RuntimeError(
                "Production ADMIN_USERNAME and VIEWER_USERNAME must be different."
            )
    elif not secret_key:
        secret_key = _DEVELOPMENT_SECRET_KEY

    app.config.update(
        SECRET_KEY=secret_key,
        DEBUG=project_environment == "DEV",
        SESSION_COOKIE_HTTPONLY=True,
        SESSION_COOKIE_SAMESITE="Lax",
        SESSION_COOKIE_SECURE=is_production,
    )
