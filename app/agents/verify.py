"""Two independent checks per claim: (1) programmatic - is the quote literally in the stored chunk?
(2) judge - does the quote actually entail the claim? A claim must pass both."""
from __future__ import annotations

import re

from ..models import Entailment, TaskResult
from ..orchestrator.registry import handler

SYSTEM = "You are a strict fact-checking judge. Decide if the QUOTE, on its own, supports the CLAIM."


def norm(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip().lower()


@handler("verify")
async def verify(ctx):
    rows = await ctx.pool.fetch(
        """SELECT c.id AS claim_id, c.entity, c.attribute, c.value, e.id AS ev_id, e.quote, ch.text
           FROM claims c JOIN evidence_links e ON e.claim_id=c.id JOIN chunks ch ON ch.id=e.chunk_id
           WHERE c.run_id=$1 AND c.status='extracted'""", ctx.run_id)   # resumable: skips already-judged claims
    stats = {"supported": 0, "rejected": 0}
    for r in rows:
        if norm(r["quote"]) not in norm(r["text"]):
            ok, note = False, "quote is not a literal substring of the source chunk"
        else:
            j = await ctx.llm.structured(
                ctx, system=SYSTEM, schema=Entailment,
                prompt=f"CLAIM: {r['entity']} | {r['attribute']} = {r['value']}\nQUOTE: {r['quote']}")
            ok, note = j.verdict == "supports", j.note or j.verdict
        await ctx.pool.execute("UPDATE evidence_links SET verified=$2, verification_note=$3 WHERE id=$1",
                               r["ev_id"], ok, note)
        await ctx.pool.execute("UPDATE claims SET status=$2 WHERE id=$1", r["claim_id"], "supported" if ok else "rejected")
        stats["supported" if ok else "rejected"] += 1
    await ctx.emit("verification_done", **stats)
    return TaskResult(output=stats)
