from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time

from pydantic import BaseModel

from ..errors import SchemaError
from .providers import Provider


class RateLimiter:
    """Spaces calls to stay under a requests-per-minute cap (free tiers are RPM-limited)."""

    def __init__(self, rpm: int):
        self.interval = 60.0 / rpm if rpm > 0 else 0.0
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        if not self.interval:
            return
        async with self._lock:
            now = time.monotonic()
            wait = self._next - now
            self._next = max(now, self._next) + self.interval
        if wait > 0:
            await asyncio.sleep(wait)


def _strip_fences(text: str) -> str:
    return re.sub(r"^```(?:json)?\s*|\s*```$", "", text.strip())


class LLMClient:
    """Bounded, typed LLM step: schema-validated output, per-run budget, content-addressed cache, full logging."""

    def __init__(self, pool, provider: Provider, rpm: int = 0):
        self.pool, self.provider, self.limiter = pool, provider, RateLimiter(rpm)

    async def structured(self, ctx, *, system: str, prompt: str, schema: type[BaseModel]) -> BaseModel:
        p = self.provider
        schema_json = schema.model_json_schema()
        full_prompt = f"{prompt}\n\nRespond with JSON only, matching this JSON Schema:\n{json.dumps(schema_json)}"
        key = hashlib.sha256(f"{p.name}|{p.model}|{system}|{full_prompt}".encode()).hexdigest()

        async with self.pool.acquire() as c:
            hit = await c.fetchrow(
                "SELECT raw_output FROM llm_calls WHERE cache_key=$1 AND error IS NULL AND NOT cached "
                "ORDER BY created_at DESC LIMIT 1", key)

        cached, in_tok, out_tok, latency = bool(hit), 0, 0, 0
        if hit:
            text = hit["raw_output"]
        else:
            await ctx.charge("llm_calls")               # cache hits are free; only real calls spend budget
            await self.limiter.acquire()
            t0 = time.monotonic()
            res = await p.generate(system, full_prompt, schema.__name__, schema_json)
            text, in_tok, out_tok = res.text, res.input_tokens, res.output_tokens
            latency = int((time.monotonic() - t0) * 1000)

        err, obj = None, None
        try:
            obj = schema.model_validate_json(_strip_fences(text))
        except ValueError as e:                         # pydantic ValidationError is a ValueError
            err = str(e)[:1500]

        async with self.pool.acquire() as c:
            await c.execute(
                "INSERT INTO llm_calls(run_id,task_id,provider,model,schema_name,cache_key,system,prompt,raw_output,"
                "input_tokens,output_tokens,latency_ms,cached,error) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)",
                ctx.run_id, ctx.task["id"], p.name, p.model, schema.__name__, key, system, full_prompt, text,
                in_tok, out_tok, latency, cached, err)
        if err:
            raise SchemaError(f"{schema.__name__} output invalid: {err}")
        return obj
