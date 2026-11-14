"""All orchestration state transitions live here, as SQL. The LLM never decides what runs next."""
from __future__ import annotations

from ..errors import PermanentError
from ..models import Budget, TaskResult

CLAIM_SQL = """
UPDATE tasks SET status='running', attempts=attempts+1, locked_by=$1, locked_at=now(),
                 started_at=COALESCE(started_at, now())
WHERE id = (
  SELECT t.id FROM tasks t JOIN runs r ON r.id = t.run_id
  WHERE r.status='running' AND t.status='pending' AND t.available_at <= now()
    AND NOT EXISTS (                       -- every dependency must be terminal...
      SELECT 1 FROM tasks d WHERE d.id = ANY(t.depends_on)
        AND (d.status NOT IN ('succeeded','failed','skipped')
             OR (d.status <> 'succeeded' AND NOT t.allow_failed_deps)))   -- ...and succeeded, unless tolerated
  ORDER BY t.created_at, t.id
  LIMIT 1 FOR UPDATE OF t SKIP LOCKED
) RETURNING *"""


async def emit(pool_or_conn, run_id, task_id, kind: str, payload: dict | None = None) -> None:
    await pool_or_conn.execute(
        "INSERT INTO task_events(run_id, task_id, kind, payload) VALUES($1,$2,$3,$4)",
        run_id, task_id, kind, payload or {})


async def create_run(pool, question: str, budget: Budget, config_version: str = "v0"):
    async with pool.acquire() as c, c.transaction():
        run_id = await c.fetchval(
            "INSERT INTO runs(question, budget, config_version) VALUES($1,$2,$3) RETURNING id",
            question, budget.model_dump(), config_version)
        await c.execute("INSERT INTO tasks(run_id,key,type,input) VALUES($1,'plan','plan',$2)",
                        run_id, {"question": question})
        await emit(c, run_id, None, "run_created", {"question": question})
    return run_id


async def claim_task(pool, worker_id: str) -> dict | None:
    row = await pool.fetchrow(CLAIM_SQL, worker_id)
    return dict(row) if row else None


async def complete_task(pool, task: dict, result: TaskResult) -> None:
    """Mark success AND insert spawned tasks in one transaction, so a crash can't leave a half-built DAG."""
    async with pool.acquire() as c, c.transaction():
        await c.execute(
            "UPDATE tasks SET status='succeeded', output=$2, finished_at=now(), locked_by=NULL, last_error=NULL WHERE id=$1",
            task["id"], result.output)
        ids: dict[str, object] = {}
        for s in result.spawn:
            dep_ids = []
            for k in s.depends_on:
                if k not in ids:
                    ids[k] = await c.fetchval("SELECT id FROM tasks WHERE run_id=$1 AND key=$2", task["run_id"], k)
                if ids[k] is None:
                    raise PermanentError(f"spawned task {s.key!r} depends on unknown task {k!r}")
                dep_ids.append(ids[k])
            ids[s.key] = await c.fetchval(
                "INSERT INTO tasks(run_id,key,type,depends_on,input,optional,allow_failed_deps,max_attempts) "
                "VALUES($1,$2,$3,$4,$5,$6,$7,$8) RETURNING id",
                task["run_id"], s.key, s.type, dep_ids, s.input, s.optional, s.allow_failed_deps, s.max_attempts)
        if result.spawn:
            await emit(c, task["run_id"], task["id"], "tasks_spawned", {"count": len(result.spawn)})


async def fail_task(pool, task: dict, error: str, retry_in: float | None) -> None:
    if retry_in is not None:
        await pool.execute(
            "UPDATE tasks SET status='pending', locked_by=NULL, last_error=$2, "
            "available_at=now()+make_interval(secs => $3) WHERE id=$1", task["id"], error, retry_in)
        await emit(pool, task["run_id"], task["id"], "task_retry",
                   {"attempt": task["attempts"], "error": error, "retry_in_s": round(retry_in, 2)})
    else:
        await pool.execute(
            "UPDATE tasks SET status='failed', locked_by=NULL, last_error=$2, finished_at=now() WHERE id=$1",
            task["id"], error)
        await emit(pool, task["run_id"], task["id"], "task_failed", {"attempt": task["attempts"], "error": error})


async def charge(pool, run_id, counter: str, n: int = 1) -> bool:
    """Atomically spend budget; False if it would exceed the run's limit."""
    row = await pool.fetchrow(
        """UPDATE runs SET usage = jsonb_set(usage, ARRAY[$2::text],
               to_jsonb(COALESCE((usage->>$2)::int, 0) + $3::int))
           WHERE id=$1 AND COALESCE((usage->>$2)::int, 0) + $3::int <= COALESCE((budget->>('max_'||$2))::int, 2147483647)
           RETURNING usage""", run_id, counter, n)
    return row is not None


async def dep_outputs(pool, task: dict) -> dict:
    rows = await pool.fetch("SELECT key, status, output FROM tasks WHERE id = ANY($1)", task["depends_on"])
    return {r["key"]: {"status": r["status"], "output": r["output"]} for r in rows}


async def housekeeping(pool, lease_seconds: int) -> None:
    """Crash recovery, deadline enforcement, failure cascade, run finalisation. Safe to run from every worker."""
    stale = await pool.fetch(
        "UPDATE tasks SET status='pending', locked_by=NULL, available_at=now() "
        "WHERE status='running' AND locked_at < now() - make_interval(secs => $1) RETURNING id, run_id, key", lease_seconds)
    for r in stale:
        await emit(pool, r["run_id"], r["id"], "task_recovered", {"reason": "lease expired (worker presumed dead)"})

    late = await pool.fetch(
        "UPDATE runs SET status='failed', error='wall-clock budget exceeded', finished_at=now() "
        "WHERE status='running' AND extract(epoch from now()-created_at) > COALESCE((budget->>'max_seconds')::int, 2147483647) "
        "RETURNING id")
    for r in late:
        await pool.execute("UPDATE tasks SET status='skipped', last_error='run deadline', finished_at=now() "
                           "WHERE run_id=$1 AND status='pending'", r["id"])
        await emit(pool, r["id"], None, "run_deadline", {})

    while True:  # cascade: a task whose (non-tolerant) dependency failed or was skipped is skipped too
        skipped = await pool.fetch(
            "UPDATE tasks t SET status='skipped', last_error='upstream failed', finished_at=now() "
            "WHERE t.status='pending' AND NOT t.allow_failed_deps AND EXISTS "
            "(SELECT 1 FROM tasks d WHERE d.id = ANY(t.depends_on) AND d.status IN ('failed','skipped')) "
            "RETURNING t.id, t.run_id, t.key")
        for r in skipped:
            await emit(pool, r["run_id"], r["id"], "task_skipped", {"reason": "upstream failed"})
        if not skipped:
            break

    done = await pool.fetch(
        """UPDATE runs r SET finished_at=now(), status = CASE
             WHEN EXISTS (SELECT 1 FROM tasks w WHERE w.run_id=r.id AND w.type='write' AND w.status='succeeded')
               THEN CASE WHEN EXISTS (SELECT 1 FROM tasks x WHERE x.run_id=r.id AND x.status IN ('failed','skipped'))
                         THEN 'partial' ELSE 'succeeded' END
             ELSE 'failed' END
           WHERE r.status='running'
             AND NOT EXISTS (SELECT 1 FROM tasks p WHERE p.run_id=r.id AND p.status IN ('pending','running'))
           RETURNING r.id, r.status""")
    for r in done:
        await emit(pool, r["id"], None, "run_finished", {"status": r["status"]})
