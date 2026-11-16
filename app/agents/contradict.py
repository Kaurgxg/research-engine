"""Group by (entity, attribute): disagreement -> contested; agreement -> verified if official or corroborated
by >=2 independent domains; otherwise unsupported. Pure code, no LLM."""
from __future__ import annotations

import itertools

from ..models import TaskResult
from ..orchestrator.registry import handler
from .verify import norm


@handler("contradict")
async def contradict(ctx):
    rows = await ctx.pool.fetch(
        """SELECT DISTINCT c.id, c.entity, c.attribute, c.value, s.domain, s.reliability
           FROM claims c JOIN evidence_links e ON e.claim_id=c.id JOIN chunks ch ON ch.id=e.chunk_id
           JOIN sources s ON s.id=ch.source_id
           WHERE c.run_id=$1 AND c.status IN ('supported','verified','unsupported','contested')""", ctx.run_id)
    groups: dict[tuple, list] = {}
    for r in rows:
        groups.setdefault((r["entity"], r["attribute"]), []).append(r)

    counts = {"verified": 0, "contested": 0, "unsupported": 0, "contradictions": 0}
    updates: list[tuple] = []   # (claim_id, status)
    pairs: list[tuple] = []     # (run_id, claim_a, claim_b)
    for members in groups.values():
        if len({norm(m["value"]) for m in members}) > 1:
            updates += [(m["id"], "contested") for m in members]
            counts["contested"] += len(members)
            for a, b in itertools.combinations(members, 2):
                if norm(a["value"]) != norm(b["value"]):
                    pairs.append((ctx.run_id, a["id"], b["id"]))
                    counts["contradictions"] += 1
        else:
            corroborated = len({m["domain"] for m in members}) >= 2
            for m in members:
                status = "verified" if (m["reliability"] >= 0.8 or corroborated) else "unsupported"
                updates.append((m["id"], status))
                counts[status] += 1

    async with ctx.fenced_tx() as c:   # one atomic, ownership-checked commit; re-run safe (delete then rebuild)
        await c.execute("DELETE FROM contradictions WHERE run_id=$1", ctx.run_id)
        await c.executemany("UPDATE claims SET status=$2 WHERE id=$1", updates)
        await c.executemany("INSERT INTO contradictions(run_id,claim_a,claim_b,kind) VALUES($1,$2,$3,'value_mismatch')", pairs)
    await ctx.emit("contradictions_found", **counts)
    return TaskResult(output=counts)
