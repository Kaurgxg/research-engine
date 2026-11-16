"""Stage 1 + 1b: lease ownership (fencing token), heartbeats, max-attempt recovery, fenced side effects.

Needs a real Postgres (TEST_DATABASE_URL). Tests that spawn a second worker PROCESS take ~7s each.
"""
import asyncio
import functools
import os
import sys
import time
from pathlib import Path

from app.config import Settings
from app.db import apply_schema, create_pool
from app.models import TaskResult, TaskSpec
from app.orchestrator import queue
from app.orchestrator.registry import handler
from app.orchestrator.worker import worker_loop
from tests import zombie_worker  # noqa: F401  (registers the "zombie_test" handler in this process too)

DSN = os.getenv("TEST_DATABASE_URL", "postgresql://research:research@localhost:5432/research_test")
ROOT = Path(__file__).resolve().parent.parent


def async_test(fn):
    @functools.wraps(fn)
    def wrapper():
        asyncio.run(fn())
    return wrapper


# ---- helpers ------------------------------------------------------------------------------------------------
async def fresh_pool():
    pool = await create_pool(DSN)
    await apply_schema(pool)
    await pool.execute("CREATE TABLE IF NOT EXISTS test_effects"
                       "(id bigserial PRIMARY KEY, task_id uuid, writer text, note text)")
    await pool.execute("TRUNCATE runs, test_effects CASCADE")
    return pool


async def make_run(pool):
    return await pool.fetchval("INSERT INTO runs(question) VALUES('lease test') RETURNING id")


async def add_task(pool, run_id, key="x", type="noop", **kw):
    return await pool.fetchval(
        "INSERT INTO tasks(run_id,key,type,max_attempts,input) VALUES($1,$2,$3,$4,$5) RETURNING id",
        run_id, key, type, kw.get("max_attempts", 3), kw.get("input", {}))


async def age_lease(pool, task_id, seconds=3600):
    """Make a running task's lease look `seconds` old, whichever lease columns the schema has."""
    cols = {r["column_name"] for r in await pool.fetch(
        "SELECT column_name FROM information_schema.columns WHERE table_name='tasks'")}
    sets = ["locked_at = now() - make_interval(secs => $2)"]
    if "heartbeat_at" in cols:
        sets.append("heartbeat_at = now() - make_interval(secs => $2)")
    await pool.execute(f"UPDATE tasks SET {', '.join(sets)} WHERE id=$1", task_id, float(seconds))


async def attempt(coro):
    """Await coro; return the exception it raised (or None)."""
    try:
        await coro
    except Exception as e:  # noqa: BLE001
        return e
    return None


async def eventually(cond, timeout=15.0, every=0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if await cond():
            return True
        await asyncio.sleep(every)
    return False


async def close_pool(pool):
    """pool.close() waits for every connection to be released; never let a failing test hang on that."""
    try:
        await asyncio.wait_for(pool.close(), 10)
    except asyncio.TimeoutError:
        pool.terminate()


async def stop_now(tasks, stop):
    stop.set()
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


def lease_lost(e) -> bool:
    return type(e).__name__ == "LeaseLost"


# ---- Stage 1: ownership token -------------------------------------------------------------------------------
@async_test
async def test_zombie_cannot_complete_a_reclaimed_task():
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")            # A claims (attempt 1)
        await age_lease(pool, tid)                              # A stalls; its lease expires
        await queue.housekeeping(pool, lease_seconds=60)        # recovered
        b = await queue.claim_task(pool, "worker-0")            # B claims: SAME worker id on purpose
        assert b["id"] == tid and b["attempts"] == 2

        # A wakes up and tries to finish (and to spawn a follow-up task)
        err = await attempt(queue.complete_task(
            pool, a, TaskResult(output={"by": "A"}, spawn=[TaskSpec(key="from_A", type="noop")])))
        row = await pool.fetchrow("SELECT status, output FROM tasks WHERE id=$1", tid)
        assert lease_lost(err), f"expected LeaseLost, got {err!r}"
        assert row["status"] == "running" and row["output"] is None, "zombie overwrote the live attempt"
        assert await pool.fetchval("SELECT count(*) FROM tasks WHERE run_id=$1", rid) == 1, "zombie's spawn leaked"

        await queue.complete_task(pool, b, TaskResult(output={"by": "B"}))
        err = await attempt(queue.complete_task(pool, a, TaskResult(output={"by": "A"})))   # after B finished
        assert lease_lost(err)
        assert await pool.fetchval("SELECT output FROM tasks WHERE id=$1", tid) == {"by": "B"}
    finally:
        await close_pool(pool)


@async_test
async def test_zombie_cannot_fail_or_retry_a_reclaimed_task():
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")
        await age_lease(pool, tid)
        await queue.housekeeping(pool, lease_seconds=60)
        await queue.claim_task(pool, "worker-0")                # B owns it now
        for retry_in in (0.0, None):                            # zombie tries "retry" and "fail permanently"
            err = await attempt(queue.fail_task(pool, a, "zombie says boom", retry_in=retry_in))
            row = await pool.fetchrow("SELECT status, last_error FROM tasks WHERE id=$1", tid)
            assert lease_lost(err), f"retry_in={retry_in}: expected LeaseLost, got {err!r}"
            assert row["status"] == "running" and row["last_error"] is None, "zombie changed B's task"
    finally:
        await close_pool(pool)


@async_test
async def test_every_claim_gets_a_fresh_token_and_recovery_revokes_it():
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")
        await age_lease(pool, tid)
        await queue.housekeeping(pool, lease_seconds=60)
        assert await pool.fetchval("SELECT lease_token FROM tasks WHERE id=$1", tid) is None   # revoked immediately
        b = await queue.claim_task(pool, "worker-0")
        assert a["lease_token"] and b["lease_token"] and a["lease_token"] != b["lease_token"]
    finally:
        await close_pool(pool)


# ---- Stage 1: heartbeat -------------------------------------------------------------------------------------
@async_test
async def test_heartbeat_extends_the_lease_and_rejects_non_owners():
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")
        await age_lease(pool, tid)
        assert await queue.heartbeat(pool, a) is True           # owner renews
        await queue.housekeeping(pool, lease_seconds=60)
        assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) == "running"   # not reclaimed

        await age_lease(pool, tid)
        await queue.housekeeping(pool, lease_seconds=60)        # no heartbeat this time -> reclaimed
        assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) == "pending"
        assert await queue.heartbeat(pool, a) is False          # ex-owner cannot renew
    finally:
        await close_pool(pool)


@handler("hb_slow")
async def _hb_slow(ctx):
    await asyncio.sleep(2.5)                                    # 2.5x longer than the lease below
    return TaskResult(output={"ok": True})


@async_test
async def test_long_running_task_is_not_reclaimed_while_heartbeating():
    pool = await fresh_pool()
    s = Settings(database_url=DSN, lease_seconds=1, heartbeat_interval=0.25, housekeeping_interval=0.1,
                 poll_interval=0.05)
    stop = asyncio.Event()
    workers = [asyncio.create_task(worker_loop(pool, s, None, f"worker-{i}", stop)) for i in range(2)]
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid, "slow", "hb_slow")
        async def done():
            return await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) in ("succeeded", "failed")
        assert await eventually(done, timeout=20)
        row = await pool.fetchrow("SELECT status, attempts FROM tasks WHERE id=$1", tid)
        assert (row["status"], row["attempts"]) == ("succeeded", 1), f"was reclaimed mid-run: {dict(row)}"
        assert await pool.fetchval("SELECT count(*) FROM task_events WHERE run_id=$1 AND kind='task_recovered'", rid) == 0
        assert await pool.fetchval("SELECT heartbeat_at > locked_at FROM tasks WHERE id=$1", tid), "no heartbeat recorded"
    finally:
        await stop_now(workers, stop)
        await close_pool(pool)


CANCELLED: dict[str, bool] = {}


@handler("hb_sleepy")
async def _hb_sleepy(ctx):
    try:
        await asyncio.sleep(30)
    except asyncio.CancelledError:
        CANCELLED[str(ctx.task["id"])] = True
        raise
    return TaskResult(output={"by": "A"})


@async_test
async def test_losing_the_lease_cancels_the_handler_and_discards_its_result():
    pool = await fresh_pool()
    s = Settings(database_url=DSN, lease_seconds=60, heartbeat_interval=0.2, housekeeping_interval=5,
                 poll_interval=0.05)
    stop = asyncio.Event()
    workers = [asyncio.create_task(worker_loop(pool, s, None, "worker-0", stop))]
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid, "sleepy", "hb_sleepy")
        async def running():
            return await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) == "running"
        assert await eventually(running)
        # Another worker takes over and finishes (simulated): the lease token is revoked.
        await pool.execute("UPDATE tasks SET status='succeeded', output='{\"by\":\"B\"}', lease_token=NULL, "
                           "locked_by=NULL WHERE id=$1", tid)
        assert await eventually(lambda: asyncio.sleep(0, CANCELLED.get(str(tid), False)), timeout=5), \
            "handler kept running after its lease was revoked"
        async def logged():
            return await pool.fetchval(
                "SELECT count(*) FROM task_events WHERE run_id=$1 AND kind='lease_lost'", rid) == 1
        assert await eventually(logged, timeout=5)
        row = await pool.fetchrow("SELECT status, output FROM tasks WHERE id=$1", tid)
        assert (row["status"], row["output"]) == ("succeeded", {"by": "B"})
    finally:
        await stop_now(workers, stop)
        await close_pool(pool)


# ---- Stage 1: max attempts on recovery ----------------------------------------------------------------------
@async_test
async def test_recovery_enforces_max_attempts_and_cascades():
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        ins = ("INSERT INTO tasks(run_id,key,type,status,locked_by,locked_at,attempts,max_attempts,depends_on) "
               "VALUES($1,$2,'noop',$3,$4,now()-interval '1 hour',$5,3,$6) RETURNING id")
        poison = await pool.fetchval(ins, rid, "poison", "running", "dead-worker", 3, [])   # crashed on its LAST attempt
        child = await pool.fetchval(ins, rid, "child", "pending", None, 0, [poison])
        retry = await pool.fetchval(ins, rid, "retry", "running", "dead-worker", 1, [])     # attempts remain
        await queue.housekeeping(pool, lease_seconds=60)

        p = await pool.fetchrow("SELECT status, last_error, finished_at FROM tasks WHERE id=$1", poison)
        assert p["status"] == "failed", "poison task was requeued forever instead of failing"
        assert "max attempts" in p["last_error"] and p["finished_at"] is not None
        assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", child) == "skipped"   # cascade
        assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", retry) == "pending"
        assert await pool.fetchval(
            "SELECT count(*) FROM task_events WHERE task_id=$1 AND kind='task_failed'", poison) == 1
    finally:
        await close_pool(pool)


# ---- Stage 1b: fenced side effects (row-lock semantics, deterministic) --------------------------------------
@async_test
async def test_fenced_write_after_reclaim_is_rejected_and_writes_nothing():
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")
        await age_lease(pool, tid)
        await queue.housekeeping(pool, lease_seconds=60)
        await queue.claim_task(pool, "worker-0")                # B owns it

        async def zombie_write():
            async with queue.fenced_tx(pool, a) as c:
                await c.execute("INSERT INTO test_effects(task_id,writer,note) VALUES($1,'A','zombie')", tid)
        err = await attempt(zombie_write())
        assert lease_lost(err), f"expected LeaseLost, got {err!r}"
        assert await pool.fetchval("SELECT count(*) FROM test_effects") == 0
    finally:
        await close_pool(pool)


@async_test
async def test_recovery_never_preempts_an_in_flight_fenced_write():
    """The fence holds a row lock: recovery must skip (not block on, not steal) a task whose owner is mid-write."""
    pool = await fresh_pool()
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")
        await age_lease(pool, tid)                              # lease is stale...
        async with queue.fenced_tx(pool, a) as c:               # ...but A is in the middle of a write
            await c.execute("INSERT INTO test_effects(task_id,writer,note) VALUES($1,'A','in-flight')", tid)
            await asyncio.wait_for(queue.housekeeping(pool, lease_seconds=60), timeout=5)   # must not block
            assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) == "running"
        # A committed; its write happened-before any reclaim.
        assert await pool.fetchval("SELECT count(*) FROM test_effects") == 1
        await queue.housekeeping(pool, lease_seconds=60)
        assert await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) == "pending"
    finally:
        await close_pool(pool)


@async_test
async def test_fence_rechecks_ownership_after_waiting_on_a_concurrent_recovery():  # noqa: C901
    """Interleaving: recovery holds the task row first (uncommitted). A's fence must BLOCK, then see the revoked
    token after the commit (READ COMMITTED re-evaluation) and refuse. This is the TOCTOU case."""
    pool = await fresh_pool()
    r, r_open, t = None, False, None
    try:
        rid = await make_run(pool)
        tid = await add_task(pool, rid)
        a = await queue.claim_task(pool, "worker-0")
        r = await pool.acquire()
        tr = r.transaction()
        await tr.start()
        r_open = True
        await r.execute("UPDATE tasks SET status='pending', lease_token=NULL, locked_by=NULL WHERE id=$1", tid)

        async def zombie_write():
            async with queue.fenced_tx(pool, a) as c:
                await c.execute("INSERT INTO test_effects(task_id,writer,note) VALUES($1,'A','zombie')", tid)
        t = asyncio.create_task(zombie_write())

        async def blocked_on_row_lock():
            return await pool.fetchval(
                "SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() "
                "AND wait_event_type='Lock' AND query ILIKE '%FOR SHARE%'") >= 1
        assert await eventually(blocked_on_row_lock, timeout=5), "fence did not block on the row lock"
        assert not t.done()
        await tr.commit()
        await pool.release(r)
        r_open = False
        err = await attempt(t)
        assert lease_lost(err), f"expected LeaseLost after the lock wait, got {err!r}"
        assert await pool.fetchval("SELECT count(*) FROM test_effects") == 0
    finally:
        if r_open:
            try:
                await r.execute("ROLLBACK")
            finally:
                await pool.release(r)
        if t is not None and not t.done():
            t.cancel()
        await close_pool(pool)


# ---- Stage 1b: two genuinely independent workers ------------------------------------------------------------
async def two_process_scenario(*, fenced: bool, zombie_heartbeat: bool):
    """Worker A = separate OS process (own pool, same worker id) that freezes after claiming. Worker B = this
    process (own pool). B reclaims and finishes; then A wakes up and tries to write."""
    pool = await fresh_pool()
    rid = await make_run(pool)
    tid = await add_task(pool, rid, "z", "zombie_test", input={"freeze_seconds": 5, "fenced": fenced})
    env = {**os.environ, "WORKER_TAG": "A", "TEST_DATABASE_URL": DSN,
           "ZOMBIE_HEARTBEAT": "on" if zombie_heartbeat else "off"}
    proc = await asyncio.create_subprocess_exec(sys.executable, "-m", "tests.zombie_worker", cwd=str(ROOT), env=env,
                                                stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
    workers, stop, pool_b = [], asyncio.Event(), None
    try:
        async def a_claimed():
            return await pool.fetchval("SELECT attempts FROM tasks WHERE id=$1 AND status='running'", tid) == 1
        assert await eventually(a_claimed, timeout=15), "process A never claimed the task"

        os.environ["WORKER_TAG"] = "B"
        pool_b = await create_pool(DSN)
        s = Settings(database_url=DSN, **zombie_worker.TIMING)
        workers = [asyncio.create_task(worker_loop(pool_b, s, None, "worker-0", stop))]   # same id as A, on purpose

        async def b_finished():
            return await pool.fetchval("SELECT status FROM tasks WHERE id=$1", tid) in ("succeeded", "failed")
        assert await eventually(b_finished, timeout=20), "B never finished the reclaimed task"

        async def a_noticed():
            return await pool.fetchval("SELECT count(*) FROM task_events WHERE task_id=$1 AND kind='lease_lost'", tid) >= 1
        a_lost = await eventually(a_noticed, timeout=20)        # A wakes ~5s after claiming

        task = await pool.fetchrow("SELECT status, attempts, output FROM tasks WHERE id=$1", tid)
        notes = sorted(r["note"] for r in await pool.fetch("SELECT note FROM test_effects WHERE task_id=$1", tid))
        kinds = [r["kind"] for r in await pool.fetch("SELECT kind FROM task_events WHERE task_id=$1 ORDER BY id", tid)]
        return dict(task=dict(task), notes=notes, kinds=kinds, a_lost=a_lost)
    finally:
        if proc.returncode is None:
            proc.terminate()
        await proc.wait()
        await stop_now(workers, stop)
        if pool_b:
            await close_pool(pool_b)
        await close_pool(pool)
        os.environ.pop("WORKER_TAG", None)


B_ROWS = ["attempt2-0", "attempt2-1", "attempt2-2"]


@async_test
async def test_two_processes_frozen_zombie_with_heartbeat_cannot_corrupt_the_new_attempt():
    r = await two_process_scenario(fenced=True, zombie_heartbeat=True)
    assert r["a_lost"], f"zombie never reported lease_lost: {r['kinds']}"
    assert r["task"] == {"status": "succeeded", "attempts": 2, "output": {"attempt": 2, "writer": "B"}}
    assert r["notes"] == B_ROWS, f"zombie's rows leaked: {r['notes']}"
    assert "task_recovered" in r["kinds"] and r["kinds"].count("lease_lost") == 1


@async_test
async def test_two_processes_fence_alone_protects_when_heartbeat_cancellation_cannot_help():
    r = await two_process_scenario(fenced=True, zombie_heartbeat=False)
    assert r["a_lost"], f"zombie never reported lease_lost: {r['kinds']}"
    assert r["task"] == {"status": "succeeded", "attempts": 2, "output": {"attempt": 2, "writer": "B"}}
    assert r["notes"] == B_ROWS, f"zombie's rows leaked: {r['notes']}"


@async_test
async def test_control_unfenced_side_effects_DO_corrupt_even_with_a_fenced_completion():
    """Control experiment proving the scenario above really reproduces the race: same two processes, but the
    handler writes with plain pool queries. Completion is still fenced (output says attempt 2), yet the zombie's
    stale rows replace the new attempt's data. This is the bug Stage 1b removes."""
    r = await two_process_scenario(fenced=False, zombie_heartbeat=False)
    assert r["task"]["output"] == {"attempt": 2, "writer": "B"}
    assert r["notes"] == ["attempt1-0", "attempt1-1", "attempt1-2"], f"expected stale data, got {r['notes']}"
