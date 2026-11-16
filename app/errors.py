class TaskError(Exception):
    """Base class. Subclasses tell the orchestrator how to react."""


class TransientError(TaskError):
    """Network blips, 429s, 5xx, timeouts: retry with backoff."""


class SchemaError(TaskError):
    """LLM output failed validation: retry, feeding the error back into the prompt."""


class PermanentError(TaskError):
    """Retrying cannot help: fail the task (dependents are skipped unless they tolerate it)."""


class BudgetExceeded(PermanentError):
    """A run budget (LLM calls, searches, fetches) is exhausted."""


class LeaseLost(TaskError):
    """This worker no longer owns the task (its lease expired and the task was reclaimed or finished elsewhere).
    Discard all work. Never retry or fail the task from here: the task now belongs to someone else."""
