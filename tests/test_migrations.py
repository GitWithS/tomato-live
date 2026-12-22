"""Migrations apply cleanly: runs `alembic upgrade head` against the test database."""

import os
import subprocess
import sys

from tests.conftest import TEST_DATABASE_URL


def test_alembic_upgrade_head():
    env = {**os.environ, "DATABASE_URL": TEST_DATABASE_URL}
    result = subprocess.run(  # noqa: S603 - fixed argv
        [sys.executable, "-m", "alembic", "upgrade", "head"],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert result.returncode == 0, result.stderr
