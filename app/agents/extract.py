"""Claim extraction: chunk -> structured claims, each with a verbatim supporting quote."""
from __future__ import annotations

from ..models import ClaimExtraction, TaskResult, slug
from ..orchestrator.registry import handler

SYSTEM = ("Extract factual claims about the target entity. Each claim needs entity, attribute (snake_case), value, "
          "and a quote copied VERBATIM from the text. Do not paraphrase the quote. Return no claims if none are stated.")


@handler("extract")
async def extract(ctx):
    st = ctx.task["input"]["subtask"]
    deps = await ctx.deps()
    chunk_ids = next(iter(deps.values()))["output"]["chunk_ids"]
    # Idempotent: a retried task starts from a clean slate (evidence_links cascade).
    await ctx.pool.execute("DELETE FROM claims WHERE task_id=$1", ctx.task["id"])
    n = 0
    for cid in chunk_ids:
        row = await ctx.pool.fetchrow(
            "SELECT c.text, s.url FROM chunks c JOIN sources s ON s.id=c.source_id WHERE c.id=$1", cid)
        prompt = (f"Target entity: {st['entity']}\nTopic: {st['dimension']} ({st['question']})\n"
                  f"SOURCE: {row['url']}\nTEXT:\n{row['text']}")
        res = await ctx.llm.structured(ctx, system=SYSTEM, prompt=prompt, schema=ClaimExtraction)
        for c in res.claims:
            claim_id = await ctx.pool.fetchval(
                "INSERT INTO claims(run_id,task_id,subtask_key,entity,attribute,value,unit,confidence) "
                "VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id",
                ctx.run_id, ctx.task["id"], f"{slug(st['entity'])}_{st['dimension']}",
                st["entity"], c.attribute, c.value, c.unit, c.confidence)   # entity pinned to the canonical name
            await ctx.pool.execute("INSERT INTO evidence_links(claim_id,chunk_id,quote) VALUES($1,$2,$3)",
                                   claim_id, cid, c.quote)
            n += 1
    await ctx.emit("claims_extracted", count=n)
    return TaskResult(output={"claims": n})
