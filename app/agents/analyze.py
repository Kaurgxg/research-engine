"""Comparison matrix built from CLAIMS (entity x attribute), never from re-reading raw text."""
from ..models import TaskResult
from ..orchestrator.registry import handler


@handler("analyze")
async def analyze(ctx):
    rows = await ctx.pool.fetch("SELECT entity, attribute, value FROM claims WHERE run_id=$1", ctx.run_id)
    matrix: dict[str, dict[str, list[str]]] = {}
    for r in rows:
        vals = matrix.setdefault(r["entity"], {}).setdefault(r["attribute"], [])
        if r["value"] not in vals:
            vals.append(r["value"])
    deps = await ctx.deps()
    missing = sorted(k for k, d in deps.items() if d["status"] != "succeeded")
    if missing:
        await ctx.emit("analysis_partial", missing_branches=missing)   # graceful degradation, made visible
    return TaskResult(output={"matrix": matrix, "missing_branches": missing})
