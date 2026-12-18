"""Fixture Spark partagée par tous les tests."""
import os

import pytest

RACINE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
# Les processus Python de Spark doivent pouvoir importer le paquet src
os.environ["PYTHONPATH"] = RACINE + os.pathsep + os.environ.get("PYTHONPATH", "")

from src.common import get_spark  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    session = get_spark("tests", master="local[2]")
    yield session
    session.stop()
