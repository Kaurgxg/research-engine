from __future__ import annotations

import os
from dataclasses import dataclass, field


def parse_inject(raw: str) -> list[dict]:
    """'extract:|transient|1,ingest:aws|permanent' -> failure-injection rules (for testing recovery)."""
    rules = []
    for part in filter(None, (p.strip() for p in raw.split(","))):
        f = part.split("|")
        rules.append({
            "match": f[0],
            "mode": f[1] if len(f) > 1 else "transient",   # transient | schema | permanent
            "times": int(f[2]) if len(f) > 2 else 1,       # fail the first N attempts
        })
    return rules


@dataclass
class Settings:
    database_url: str = "postgresql://research:research@localhost:5432/research"
    llm_provider: str = "fake"
    llm_model: str = ""
    gemini_api_key: str = ""
    ollama_host: str = "http://localhost:11434"
    llm_rpm: int = 10
    embedded_workers: bool = True
    worker_count: int = 2
    poll_interval: float = 0.3
    housekeeping_interval: float = 0.5
    lease_seconds: int = 60         # no heartbeat for this long => owner presumed dead, task is recovered
    heartbeat_interval: float = 20  # keep well below lease_seconds (rule of thumb: lease/3)
    task_timeout: float = 120
    retry_base: float = 2.0         # backoff = retry_base * 2**(attempt-1), jittered
    inject: list[dict] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> "Settings":
        e = os.getenv
        return cls(
            database_url=e("DATABASE_URL", cls.database_url),
            llm_provider=e("LLM_PROVIDER", "fake"),
            llm_model=e("LLM_MODEL", ""),
            gemini_api_key=e("GEMINI_API_KEY", ""),
            ollama_host=e("OLLAMA_HOST", cls.ollama_host),
            llm_rpm=int(e("LLM_RPM", "10")),
            embedded_workers=e("EMBEDDED_WORKERS", "1") == "1",
            worker_count=int(e("WORKER_COUNT", "2")),
            inject=parse_inject(e("FAIL_INJECT", "")),
        )
