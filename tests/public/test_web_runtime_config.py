import unittest
from unittest.mock import patch

from flask import Flask

from app.backend.auth import authenticate_user
from app.backend.runtime_config import configure_web_app
from app.server import app as dashboard_app

DEV_ENVIRONMENT = {
    "ENVIRONMENT": "DEV",
    "FLASK_SECRET_KEY": "test-only-secret-key-that-is-at-least-32-characters",
    "ADMIN_USERNAME": "test-admin",
    "ADMIN_PASSWORD": "test-only-admin-password",
    "VIEWER_USERNAME": "test-viewer",
    "VIEWER_PASSWORD": "test-only-viewer-password",
}


class TestWebRuntimeConfig(unittest.TestCase):
    def test_development_defaults_keep_debug_and_insecure_cookie_local(self):
        app = Flask(__name__)

        configure_web_app(app, DEV_ENVIRONMENT)

        self.assertTrue(app.debug)
        self.assertFalse(app.config["SESSION_COOKIE_SECURE"])
        self.assertTrue(app.config["SESSION_COOKIE_HTTPONLY"])
        self.assertEqual(app.config["SESSION_COOKIE_SAMESITE"], "Lax")

    def test_production_requires_secret_and_non_default_credentials(self):
        app = Flask(__name__)

        with self.assertRaisesRegex(RuntimeError, "FLASK_SECRET_KEY"):
            configure_web_app(app, {"ENVIRONMENT": "PROD"})

    def test_development_requires_explicit_secret_and_credentials(self):
        app = Flask(__name__)

        with self.assertRaisesRegex(RuntimeError, "FLASK_SECRET_KEY"):
            configure_web_app(app, {"ENVIRONMENT": "DEV"})

    def test_development_rejects_example_placeholders(self):
        app = Flask(__name__)
        environment = {
            **DEV_ENVIRONMENT,
            "ADMIN_PASSWORD": "replace-with-a-unique-admin-password",
        }

        with self.assertRaisesRegex(RuntimeError, "ADMIN_PASSWORD"):
            configure_web_app(app, environment)

    def test_development_rejects_short_sample_passwords(self):
        app = Flask(__name__)
        environment = {**DEV_ENVIRONMENT, "ADMIN_PASSWORD": "admin123"}

        with self.assertRaisesRegex(RuntimeError, "ADMIN_PASSWORD"):
            configure_web_app(app, environment)

    def test_development_rejects_non_loopback_bind(self):
        app = Flask(__name__)
        environment = {**DEV_ENVIRONMENT, "FLASK_HOST": "0.0.0.0"}

        with self.assertRaisesRegex(RuntimeError, "must bind to loopback"):
            configure_web_app(app, environment)

    def test_production_configuration_disables_debug_and_secures_session_cookie(self):
        app = Flask(__name__)
        environment = {
            "ENVIRONMENT": "PROD",
            "FLASK_SECRET_KEY": "a-unique-production-secret-key-long-enough",
            "ADMIN_USERNAME": "market-admin",
            "ADMIN_PASSWORD": "a-strong-admin-password",
            "VIEWER_USERNAME": "market-viewer",
            "VIEWER_PASSWORD": "a-strong-viewer-password",
        }

        configure_web_app(app, environment)

        self.assertFalse(app.debug)
        self.assertTrue(app.config["SESSION_COOKIE_SECURE"])
        self.assertEqual(app.secret_key, environment["FLASK_SECRET_KEY"])

    def test_production_rejects_default_passwords(self):
        app = Flask(__name__)
        environment = {
            "ENVIRONMENT": "PRODUCTION",
            "FLASK_SECRET_KEY": "a-unique-production-secret-key-long-enough",
            "ADMIN_USERNAME": "market-admin",
            "ADMIN_PASSWORD": "admin123",
            "VIEWER_USERNAME": "market-viewer",
            "VIEWER_PASSWORD": "a-strong-viewer-password",
        }

        with self.assertRaisesRegex(RuntimeError, "ADMIN_PASSWORD"):
            configure_web_app(app, environment)

    def test_production_rejects_whitespace_only_password(self):
        app = Flask(__name__)
        environment = {
            "ENVIRONMENT": "PROD",
            "FLASK_SECRET_KEY": "a-unique-production-secret-key-long-enough",
            "ADMIN_USERNAME": "market-admin",
            "ADMIN_PASSWORD": "            ",
            "VIEWER_USERNAME": "market-viewer",
            "VIEWER_PASSWORD": "a-strong-viewer-password",
        }

        with self.assertRaisesRegex(RuntimeError, "ADMIN_PASSWORD"):
            configure_web_app(app, environment)

    def test_authentication_does_not_fall_back_to_sample_credentials(self):
        with patch.dict("os.environ", {"ENVIRONMENT": "DEV"}, clear=True):
            self.assertIsNone(authenticate_user("admin", "admin123"))
            self.assertIsNone(authenticate_user("visitor", "visitor123"))

    def test_health_endpoint_returns_liveness_status(self):
        response = dashboard_app.test_client().get("/health")

        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), {"status": "ok"})


if __name__ == "__main__":
    unittest.main()
