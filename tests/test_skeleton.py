"""End-to-end tests against a real Postgres+pgvector. Set TEST_DATABASE_URL (default: local research_test DB)."""
import asyncio
import os

import pytest

from app.config import Settings, parse_inject
from app.db import apply_schema, create_pool
from app.llm import build_llm
from app.models import Budget
from app.orchestrator import queue
from app.orchestrator.worker import start_workers, stop_workers

DSN = os.getenv("TEST_DATABASE_URL", "postgresql://research:research@localhost:5432/research_test")
Q = "Compare the current cloud infrastructure offerings of AWS, Azure and Google Cloud for a startup."


async def run_pipeline(inject="", budget=None, timeout=60):
    pool = await create_pool(DSN)
    await apply_schema(pool)
    await pool.execute("TRUNCATE runs, http_cache, eval_cases CASCADE")
    s = Settings(database_url=DSN, retry_base=0.05, poll_interval=0.05, housekeeping_interval=0.1,
                 inject=parse_inject(inject))
    tasks, stop = start_workers(pool, s, build_llm(pool, s), 3)
    run_id = await queue.create_run(pool, Q, budget or Budget())
    try:
        for _ in range(int(timeout / 0.1)):
            if await pool.fetchval("SELECT status FROM runs WHERE id=$1", run_id) != "running":
                break
            await asyncio.sleep(0.1)
    finally:
        await stop_workers(tasks, stop)
    return pool, run_id


def go(coro):
    return asyncio.run(coro)


async def _happy():
    pool, rid = await run_pipeline()
    try:
        assert await pool.fetchval("SELECT status FROM runs WHERE id=$1", rid) == "succeeded"
        st = {r["status"]: r["n"] for r in await pool.fetch(
            "SELECT status, count(*) n FROM claims WHERE run_id=$1 GROUP BY status", rid)}
        assert st == {"verified": 16, "contested": 2, "rejected": 1}, st          # hallucinated quote rejected
        assert await pool.fetchval("SELECT count(*) FROM contradictions WHERE run_id=$1", rid) == 1
        # Citation integrity: every cited claim exists and is verified/contested; nothing uncited in sections.
        for sec in await pool.fetch("SELECT * FROM report_sections WHERE run_id=$1 AND heading<>'Limitations'", rid):
            for p in sec["paragraphs"]:
                assert p["claim_ids"]
            for cid in sec["claim_ids"]:
                assert await pool.fetchval("SELECT status FROM claims WHERE id=$1", cid) in ("verified", "contested")
        assert await pool.fetchval("SELECT count(*) FROM report_sections WHERE run_id=$1 AND heading='Limitations'", rid) == 1
    finally:
        await pool.close()


def test_happy_path_verifies_rejects_and_flags_conflict():
    go(_happy())


async def _retries():
    pool, rid = await run_pipeline(inject="extract:|transient|2")   # every extract fails twice, then succeeds
    try:
        assert await pool.fetchval("SELECT status FROM runs WHERE id=$1", rid) == "succeeded"
        assert await pool.fetchval("SELECT count(*) FROM task_events WHERE run_id=$1 AND kind='task_retry'", rid) == 18
        assert await pool.fetchval("SELECT count(*) FROM claims WHERE run_id=$1", rid) == 19   # no duplicates after retries
    finally:
        await pool.close()


def test_transient_failures_are_retried_idempotently():
    go(_retries())


async def _partial():
    pool, rid = await run_pipeline(inject="ingest:azure_managed_kubernetes|permanent")
    try:
        assert await pool.fetchval("SELECT status FROM runs WHERE id=$1", rid) == "partial"
        assert await pool.fetchval("SELECT status FROM tasks WHERE run_id=$1 AND key='ingest:azure_managed_kubernetes'", rid) == "failed"
        assert await pool.fetchval("SELECT status FROM tasks WHERE run_id=$1 AND key='extract:azure_managed_kubernetes'", rid) == "skipped"
        assert await pool.fetchval("SELECT count(*) FROM report_sections WHERE run_id=$1", rid) > 0   # report still produced
        out = await pool.fetchval("SELECT output FROM tasks WHERE run_id=$1 AND key='analyze'", rid)
        assert out["missing_branches"] == ["extract:azure_managed_kubernetes"]
    finally:
        await pool.close()


def test_one_dead_branch_degrades_gracefully():
    go(_partial())


async def _budget():
    pool, rid = await run_pipeline(budget=Budget(max_llm_calls=0))
    try:
        assert await pool.fetchval("SELECT status FROM runs WHERE id=$1", rid) == "failed"
        assert "budget" in await pool.fetchval("SELECT last_error FROM tasks WHERE run_id=$1 AND key='plan'", rid)
    finally:
        await pool.close()


def test_budget_is_enforced_by_the_orchestrator():
    go(_budget())


async def _crash():
    pool, rid = await run_pipeline()
    try:
        await pool.execute("INSERT INTO runs(id,question) VALUES('00000000-0000-0000-0000-000000000001','crash test')")
        tid = await pool.fetchval(
            "INSERT INTO tasks(run_id,key,type,status,locked_by,locked_at,attempts) "
            "VALUES('00000000-0000-0000-0000-000000000001','x','plan','running','dead-worker', now()-interval '1 hour',1) RETURNING id")
        await queue.housekeeping(pool, lease_seconds=120)
        assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) == "pending"   # orphan reclaimed
    finally:
        await pool.close()


def test_orphaned_task_from_dead_worker_is_recovered():
    go(_crash())
