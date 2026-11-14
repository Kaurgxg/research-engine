from __future__ import annotations

from typing import Awaitable, Callable

HANDLERS: dict[str, Callable] = {}


def handler(task_type: str):
    def deco(fn: Callable[..., Awaitable]):
        HANDLERS[task_type] = fn
        return fn
    return deco
