"""Helper for the two-process fencing tests (not a test module).

Run as a separate OS process (`python -m tests.zombie_worker`) it is an independent worker with its own
connection pool. For the task's first attempt it calls time.sleep(), which blocks the whole event loop exactly
like a CPU-bound call or a paused process would: no heartbeats can run, the lease expires, and another worker
reclaims the task. When it wakes up it is a zombie.
"""
import asyncio
import os
import time

from app.config import Settings
from app.db import create_pool
from app.models import TaskResult
from app.orchestrator.registry import handler
from app.orchestrator.worker import worker_loop

DSN = os.getenv("TEST_DATABASE_URL", "postgresql://research:research@localhost:5432/research_test")
TIMING = dict(lease_seconds=2, heartbeat_interval=0.5, housekeeping_interval=0.2, poll_interval=0.05, retry_base=0.05)


@handler("zombie_test")
async def zombie_test(ctx):
    inp, attempt, tag = ctx.task["input"], ctx.task["attempts"], os.getenv("WORKER_TAG", "?")
    if attempt == 1 and inp.get("freeze_seconds"):
        time.sleep(float(inp["freeze_seconds"]))          # blocking on purpose
    rows = [(ctx.task["id"], tag, f"attempt{attempt}-{i}") for i in range(3)]
    if inp.get("fenced", True):
        async with ctx.fenced_tx() as c:                  # ownership-checked, atomic
            await c.execute("DELETE FROM test_effects WHERE task_id=$1", ctx.task["id"])
            await c.executemany("INSERT INTO test_effects(task_id,writer,note) VALUES($1,$2,$3)", rows)
    else:                                                 # the hazard Stage 1b removes: plain, unchecked writes
        await ctx.pool.execute("DELETE FROM test_effects WHERE task_id=$1", ctx.task["id"])
        await ctx.pool.executemany("INSERT INTO test_effects(task_id,writer,note) VALUES($1,$2,$3)", rows)
    return TaskResult(output={"attempt": attempt, "writer": tag})


async def main() -> None:
    timing = dict(TIMING)
    if os.getenv("ZOMBIE_HEARTBEAT") == "off":
        timing["heartbeat_interval"] = 3600               # no heartbeat, so only the fence can protect us
    pool = await create_pool(DSN, max_size=4)
    # Same worker id as the other process ON PURPOSE: ids must not be what identifies an owner.
    await worker_loop(pool, Settings(database_url=DSN, **timing), None, "worker-0", asyncio.Event())


if __name__ == "__main__":
    asyncio.run(main())
