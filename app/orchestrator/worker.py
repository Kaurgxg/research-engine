from __future__ import annotations

import asyncio
import random
import time
import traceback

import httpx

from .. import agents  # noqa: F401  (registers handlers)
from ..errors import LeaseLost, PermanentError, SchemaError, TransientError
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


async def _heartbeat(pool, settings, task: dict, lost: asyncio.Event, handler_task: asyncio.Task) -> None:
    """Renew the lease while the handler runs. If the lease is gone (or we cannot prove ownership for a full lease
    period) cancel the handler: its result would be discarded anyway, so stop spending money on it."""
    last_ok = time.monotonic()
    while True:
        await asyncio.sleep(settings.heartbeat_interval)
        try:
            alive: bool | None = await queue.heartbeat(pool, task)
        except Exception:  # noqa: BLE001  (DB hiccup: tolerate until a whole lease period has passed)
            alive = None
        if alive:
            last_ok = time.monotonic()
        elif alive is False or time.monotonic() - last_ok > settings.lease_seconds:
            lost.set()
            handler_task.cancel()
            return


async def run_task(pool, settings, llm, worker_id: str, task: dict) -> None:
    ctx = TaskContext(pool, task, llm, settings)
    await ctx.emit("task_started", attempt=task["attempts"], worker=worker_id)
    t0 = time.monotonic()
    lost, hb = asyncio.Event(), None
    try:
        fn = HANDLERS.get(task["type"])
        if fn is None:
            raise PermanentError(f"no handler for task type {task['type']!r}")
        maybe_inject(settings, task)
        handler_task = asyncio.ensure_future(fn(ctx))
        hb = asyncio.create_task(_heartbeat(pool, settings, task, lost, handler_task))
        try:
            result = await asyncio.wait_for(handler_task, settings.task_timeout)
        except asyncio.CancelledError:
            if lost.is_set():       # cancelled by our own heartbeat, not by shutdown
                raise LeaseLost("lease lost while the handler was running") from None
            raise
        await queue.complete_task(pool, task, result)
        await ctx.emit("task_succeeded", ms=int((time.monotonic() - t0) * 1000), spawned=len(result.spawn))
    except asyncio.CancelledError:
        raise  # shutdown mid-task: the lease expires and another worker resumes it
    except LeaseLost as e:
        await ctx.emit("lease_lost", attempt=task["attempts"], worker=worker_id, detail=str(e))   # result discarded
    except Exception as e:  # noqa: BLE001
        msg = f"{type(e).__name__}: {e}"
        if not isinstance(e, (RETRYABLE, PermanentError)):
            await ctx.emit("unexpected_error", traceback=traceback.format_exc()[-1500:])
        try:
            if isinstance(e, RETRYABLE) and task["attempts"] < task["max_attempts"]:
                delay = min(60.0, settings.retry_base * 2 ** (task["attempts"] - 1)) * (0.5 + random.random())
                await queue.fail_task(pool, task, msg, retry_in=delay)
            else:
                await queue.fail_task(pool, task, msg, retry_in=None)
        except LeaseLost as le:     # we failed, but the task is no longer ours to fail
            await ctx.emit("lease_lost", attempt=task["attempts"], worker=worker_id, detail=str(le))
    finally:
        if hb is not None:
            hb.cancel()
            await asyncio.gather(hb, return_exceptions=True)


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
