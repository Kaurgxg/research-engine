from __future__ import annotations

from contextlib import asynccontextmanager
from uuid import UUID

from fastapi import FastAPI, HTTPException

from .config import Settings
from .db import apply_schema, create_pool
from .llm import build_llm
from .models import RunCreate
from .orchestrator import queue
from .orchestrator.worker import start_workers, stop_workers


@asynccontextmanager
async def lifespan(app: FastAPI):
    s = Settings.from_env()
    app.state.settings = s
    app.state.pool = pool = await create_pool(s.database_url)
    await apply_schema(pool)
    workers = None
    if s.embedded_workers:   # for local dev; in production run `python -m app.worker_main` separately
        workers = start_workers(pool, s, build_llm(pool, s), s.worker_count)
    yield
    if workers:
        await stop_workers(*workers)
    await pool.close()


app = FastAPI(title="Research Engine", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/runs", status_code=202)
async def create_run(body: RunCreate):
    run_id = await queue.create_run(app.state.pool, body.question, body.budget)
    return {"id": run_id, "status": "running"}


@app.get("/runs")
async def list_runs(limit: int = 20):
    rows = await app.state.pool.fetch(
        "SELECT id, question, status, created_at, finished_at FROM runs ORDER BY created_at DESC LIMIT $1", min(limit, 100))
    return [dict(r) for r in rows]


@app.get("/runs/{run_id}")
async def get_run(run_id: UUID):
    pool = app.state.pool
    run = await pool.fetchrow("SELECT * FROM runs WHERE id=$1", run_id)
    if not run:
        raise HTTPException(404, "run not found")
    by_status = await pool.fetch("SELECT status, count(*) n FROM tasks WHERE run_id=$1 GROUP BY status", run_id)
    tasks = await pool.fetch(
        "SELECT key, type, status, attempts, last_error FROM tasks WHERE run_id=$1 ORDER BY created_at, key", run_id)
    return {**dict(run), "task_counts": {r["status"]: r["n"] for r in by_status}, "tasks": [dict(t) for t in tasks]}


@app.get("/runs/{run_id}/trace")
async def get_trace(run_id: UUID, after: int = 0, limit: int = 500):
    rows = await app.state.pool.fetch(
        "SELECT e.id, e.ts, e.kind, e.payload, t.key AS task FROM task_events e LEFT JOIN tasks t ON t.id=e.task_id "
        "WHERE e.run_id=$1 AND e.id>$2 ORDER BY e.id LIMIT $3", run_id, after, min(limit, 2000))
    return [dict(r) for r in rows]


@app.get("/runs/{run_id}/report")
async def get_report(run_id: UUID):
    pool = app.state.pool
    run = await pool.fetchrow("SELECT id, question, status FROM runs WHERE id=$1", run_id)
    if not run:
        raise HTTPException(404, "run not found")
    sections = await pool.fetch("SELECT heading, paragraphs FROM report_sections WHERE run_id=$1 ORDER BY position", run_id)
    claims = await pool.fetch(
        """SELECT c.id, c.entity, c.attribute, c.value, c.status,
                  COALESCE(json_agg(json_build_object('quote', e.quote, 'url', s.url, 'verified', e.verified,
                           'reliability', s.reliability)) FILTER (WHERE e.id IS NOT NULL), '[]') AS evidence
           FROM claims c LEFT JOIN evidence_links e ON e.claim_id=c.id LEFT JOIN chunks ch ON ch.id=e.chunk_id
           LEFT JOIN sources s ON s.id=ch.source_id WHERE c.run_id=$1 GROUP BY c.id""", run_id)
    contradictions = await pool.fetch(
        "SELECT claim_a, claim_b, kind, resolution FROM contradictions WHERE run_id=$1", run_id)
    import json
    return {"run": dict(run), "sections": [dict(s) for s in sections],
            "claims": {str(c["id"]): {**{k: c[k] for k in ("entity", "attribute", "value", "status")},
                                      "evidence": json.loads(c["evidence"]) if isinstance(c["evidence"], str) else c["evidence"]}
                       for c in claims},
            "contradictions": [dict(c) for c in contradictions]}
