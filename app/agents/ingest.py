"""Fetch -> extract text -> chunk -> store. Phase 3: httpx + trafilatura + embeddings + http_cache."""
from __future__ import annotations

import hashlib

from .. import fixtures
from ..models import TaskResult
from ..orchestrator.registry import handler


def chunk_text(text: str, max_chars: int = 1200) -> list[str]:
    chunks, cur = [], ""
    for para in (p.strip() for p in text.split("\n\n") if p.strip()):
        if cur and len(cur) + len(para) > max_chars:
            chunks.append(cur)
            cur = ""
        cur = f"{cur}\n\n{para}".strip()
    return chunks + ([cur] if cur else [])


@handler("ingest")
async def ingest(ctx):
    deps = await ctx.deps()
    source_ids = next(iter(deps.values()))["output"]["source_ids"]
    chunk_ids = []
    for sid in source_ids:
        url = await ctx.pool.fetchval("SELECT url FROM sources WHERE id=$1", sid)
        await ctx.charge("fetches")
        text = fixtures.fetch(url)
        async with ctx.fenced_tx() as c:
            await c.execute("UPDATE sources SET content_hash=$2, status='fetched', fetched_at=now() WHERE id=$1",
                            sid, hashlib.sha256(text.encode()).hexdigest())
            for pos, piece in enumerate(chunk_text(text)):
                cid = await c.fetchval(
                    "INSERT INTO chunks(source_id,position,text) VALUES($1,$2,$3) "
                    "ON CONFLICT (source_id,position) DO UPDATE SET text=EXCLUDED.text RETURNING id", sid, pos, piece)
                chunk_ids.append(str(cid))
    await ctx.emit("ingested", sources=len(source_ids), chunks=len(chunk_ids))
    return TaskResult(output={"chunk_ids": chunk_ids})
