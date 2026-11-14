from __future__ import annotations

import asyncio
import random
import time
import traceback

import httpx

from .. import agents  # noqa: F401  (registers handlers)
from ..errors import PermanentError, SchemaError, TransientError
from . import queue
from .context import TaskContext
from .registry import HANDLERS

RETRYABLE = (TransientError, SchemaError, asyncio.TimeoutError, httpx.TransportError)


def maybe_inject(settings, task: dict) -> None:
    """Deterministic failure injection so recovery paths are testable, not hoped-for."""
    for rule in settings.inject:
        if rule["match"] in task["key"] and (rule["mode"] == "permanent" or task["attempts"] <= rule["times"]):
            exc = {"permanent": PermanentError, "schema": SchemaError}.get(rule["mode"], TransientError)
            raise exc(f"injected {rule['mode']} failure")


async def run_task(pool, settings, llm, worker_id: str, task: dict) -> None:
    ctx = TaskContext(pool, task, llm, settings)
    await ctx.emit("task_started", attempt=task["attempts"], worker=worker_id)
    t0 = time.monotonic()
    try:
        fn = HANDLERS.get(task["type"])
        if fn is None:
            raise PermanentError(f"no handler for task type {task['type']!r}")
        maybe_inject(settings, task)
        result = await asyncio.wait_for(fn(ctx), settings.task_timeout)
        await queue.complete_task(pool, task, result)
        await ctx.emit("task_succeeded", ms=int((time.monotonic() - t0) * 1000), spawned=len(result.spawn))
    except asyncio.CancelledError:
        raise  # shutdown mid-task: the lease expires and another worker resumes it
    except Exception as e:  # noqa: BLE001
        msg = f"{type(e).__name__}: {e}"
        if not isinstance(e, (RETRYABLE, PermanentError)):
            await ctx.emit("unexpected_error", traceback=traceback.format_exc()[-1500:])
        if isinstance(e, RETRYABLE) and task["attempts"] < task["max_attempts"]:
            delay = min(60.0, settings.retry_base * 2 ** (task["attempts"] - 1)) * (0.5 + random.random())
            await queue.fail_task(pool, task, msg, retry_in=delay)
        else:
            await queue.fail_task(pool, task, msg, retry_in=None)


async def worker_loop(pool, settings, llm, worker_id: str, stop: asyncio.Event) -> None:
    last_hk = 0.0
    while not stop.is_set():
        if time.monotonic() - last_hk >= settings.housekeeping_interval:
            await queue.housekeeping(pool, settings.lease_seconds)
            last_hk = time.monotonic()
        task = await queue.claim_task(pool, worker_id)
        if task is None:
            try:
                await asyncio.wait_for(stop.wait(), settings.poll_interval)
            except asyncio.TimeoutError:
                pass
            continue
        await run_task(pool, settings, llm, worker_id, task)


def start_workers(pool, settings, llm, n: int):
    stop = asyncio.Event()
    tasks = [asyncio.create_task(worker_loop(pool, settings, llm, f"worker-{i}", stop)) for i in range(n)]
    return tasks, stop


async def stop_workers(tasks, stop: asyncio.Event) -> None:
    stop.set()
    await asyncio.gather(*tasks, return_exceptions=True)
