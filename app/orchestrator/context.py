from __future__ import annotations

from dataclasses import dataclass

from ..errors import BudgetExceeded
from . import queue


@dataclass
class TaskContext:
    """What an agent is allowed to touch: its task, the DB, the LLM client, budget and trace."""
    pool: object
    task: dict
    llm: object
    settings: object

    @property
    def run_id(self):
        return self.task["run_id"]

    async def emit(self, kind: str, **payload) -> None:
        await queue.emit(self.pool, self.run_id, self.task["id"], kind, payload)

    async def charge(self, counter: str, n: int = 1) -> None:
        if not await queue.charge(self.pool, self.run_id, counter, n):
            await self.emit("budget_exceeded", counter=counter)
            raise BudgetExceeded(f"run budget exhausted: {counter}")

    def fenced_tx(self):
        """Use for EVERY write of task-derived state. See queue.fenced_tx for the locking semantics."""
        return queue.fenced_tx(self.pool, self.task)

    async def deps(self) -> dict:
        return await queue.dep_outputs(self.pool, self.task)
