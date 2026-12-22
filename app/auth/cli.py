"""Create (or reuse) the admin user and print an admin token.

Usage:  python -m app.auth.cli admin

There is deliberately no HTTP endpoint that can create an admin.
"""

import asyncio
import sys

from sqlalchemy import text

from app.auth.tokens import issue_token
from app.core.config import get_settings
from app.core.db import create_engine

ADMIN_EMAIL = "admin@tomato-live.local"


async def mint_admin_token() -> str:
    settings = get_settings()
    engine = create_engine(settings)
    try:
        async with engine.begin() as conn:
            admin_id = (
                await conn.execute(
                    text(
                        "INSERT INTO users (role, name, email) VALUES ('admin', 'Admin', :email) "
                        "ON CONFLICT (email) DO UPDATE SET name = EXCLUDED.name RETURNING id"
                    ),
                    {"email": ADMIN_EMAIL},
                )
            ).scalar_one()
    finally:
        await engine.dispose()
    return issue_token(
        admin_id,
        "admin",
        secret=settings.jwt_secret,
        issuer=settings.jwt_issuer,
        ttl_seconds=settings.jwt_ttl_seconds,
    )


def main() -> None:
    if sys.argv[1:] != ["admin"]:
        sys.exit("usage: python -m app.auth.cli admin")
    print(asyncio.run(mint_admin_token()))


if __name__ == "__main__":
    main()
