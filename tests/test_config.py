"""Settings."""

import pytest
from pydantic import ValidationError

from app.core.config import Settings


@pytest.mark.parametrize(
    "raw",
    ["postgres://u:p@h:5432/d", "postgresql://u:p@h:5432/d", "postgresql+asyncpg://u:p@h:5432/d"],
)
def test_database_url_normalised_for_asyncpg(raw):
    s = Settings(_env_file=None, database_url=raw)
    assert s.database_url == "postgresql+asyncpg://u:p@h:5432/d"


def test_production_refuses_default_jwt_secret():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, app_env="production")


def test_production_refuses_short_jwt_secret():
    with pytest.raises(ValidationError):
        Settings(_env_file=None, app_env="production", jwt_secret="short")


def test_production_accepts_strong_secret():
    s = Settings(_env_file=None, app_env="production", jwt_secret="x" * 48)
    assert s.app_env == "production"


def test_eval_disabled_by_default():
    assert Settings(_env_file=None).eval_enabled is False
