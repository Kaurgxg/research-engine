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
    found = []   # compute first (LLM calls, cached) ...
    for cid in chunk_ids:
        row = await ctx.pool.fetchrow(
            "SELECT c.text, s.url FROM chunks c JOIN sources s ON s.id=c.source_id WHERE c.id=$1", cid)
        prompt = (f"Target entity: {st['entity']}\nTopic: {st['dimension']} ({st['question']})\n"
                  f"SOURCE: {row['url']}\nTEXT:\n{row['text']}")
        res = await ctx.llm.structured(ctx, system=SYSTEM, prompt=prompt, schema=ClaimExtraction)
        found += [(cid, c) for c in res.claims]
    subtask_key = f"{slug(st['entity'])}_{st['dimension']}"
    async with ctx.fenced_tx() as c:   # ... then commit everything atomically, only while we still own the task
        await c.execute("DELETE FROM claims WHERE task_id=$1", ctx.task["id"])   # idempotent re-run (cascades evidence)
        for cid, cl in found:
            claim_id = await c.fetchval(
                "INSERT INTO claims(run_id,task_id,subtask_key,entity,attribute,value,unit,confidence) "
                "VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id",
                ctx.run_id, ctx.task["id"], subtask_key,
                st["entity"], cl.attribute, cl.value, cl.unit, cl.confidence)   # entity pinned to the canonical name
            await c.execute("INSERT INTO evidence_links(claim_id,chunk_id,quote) VALUES($1,$2,$3)",
                            claim_id, cid, cl.quote)
    await ctx.emit("claims_extracted", count=len(found))
    return TaskResult(output={"claims": len(found)})
