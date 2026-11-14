from __future__ import annotations

import json
from pathlib import Path

import asyncpg

SCHEMA_PATH = Path(__file__).resolve().parent.parent / "db" / "schema.sql"


async def _init(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str, max_size: int = 12) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn, init=_init, min_size=1, max_size=max_size)


async def apply_schema(pool: asyncpg.Pool) -> None:
    async with pool.acquire() as c:
        await c.execute(SCHEMA_PATH.read_text())
