import subprocess
import sys
import unittest


class TestContainerDependencyBoundary(unittest.TestCase):
    def test_web_imports_do_not_load_pipeline_dependencies(self):
        code = """
import sys
import app.backend
import src.database.auth

heavy_modules = ("azure", "patito", "polars")
loaded = sorted(
    name for name in sys.modules
    if any(name == module or name.startswith(module + ".") for module in heavy_modules)
)
if loaded:
    raise SystemExit(f"web imports pipeline-only modules: {loaded}")
"""
        subprocess.run([sys.executable, "-c", code], check=True)

    def test_lightweight_registry_matches_pipeline_models(self):
        from src.igdb.model_names import MODEL_NAMES
        from src.igdb.models import (
            CompanySchema,
            GameSchema,
            GenreSchema,
            PlatformSchema,
            ReleaseDateSchema,
        )

        model_names = tuple(
            sorted(
                model.__name__
                for model in (
                    CompanySchema,
                    GameSchema,
                    GenreSchema,
                    PlatformSchema,
                    ReleaseDateSchema,
                )
            )
        )

        self.assertEqual(MODEL_NAMES, model_names)


if __name__ == "__main__":
    unittest.main()
