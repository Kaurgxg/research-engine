"""Source discovery. Phase 3: real search API + seed official docs. Scoring is already deterministic."""
from __future__ import annotations

from urllib.parse import urlparse

from .. import fixtures
from ..models import TaskResult
from ..orchestrator.registry import handler


def classify_source(url: str) -> tuple[str, float]:
    """Rule-based reliability. The LLM is never asked how much to trust a source."""
    host = urlparse(url).hostname or ""
    if host.startswith(("docs.", "learn.", "cloud.")) or "official" in host:
        return "official", 0.95
    if host.startswith(("pricing.", "aws.", "azure.")):
        return "official", 0.9
    if host.startswith("blog.") or "medium" in host:
        return "blog", 0.5
    return "other", 0.4


@handler("discover")
async def discover(ctx):
    st = ctx.task["input"]["subtask"]
    await ctx.charge("searches")
    hits = fixtures.search(st["entity"], st["dimension"])
    ids = []
    async with ctx.fenced_tx() as c:     # all-or-nothing, and only while this attempt still owns the task
        for h in hits:
            stype, score = classify_source(h["url"])
            sid = await c.fetchval(
                "INSERT INTO sources(run_id,url,domain,title,source_type,reliability) VALUES($1,$2,$3,$4,$5,$6) "
                "ON CONFLICT (run_id,url) DO UPDATE SET title=EXCLUDED.title RETURNING id",   # idempotent on retry
                ctx.run_id, h["url"], urlparse(h["url"]).hostname, h["title"], stype, score)
            ids.append(str(sid))
    await ctx.emit("sources_found", urls=[h["url"] for h in hits])
    return TaskResult(output={"source_ids": ids})
