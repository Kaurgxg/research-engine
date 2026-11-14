"""Standalone worker process:  python -m app.worker_main"""
import asyncio
import signal

from .config import Settings
from .db import apply_schema, create_pool
from .llm import build_llm
from .orchestrator.worker import start_workers, stop_workers


async def main() -> None:
    s = Settings.from_env()
    pool = await create_pool(s.database_url)
    await apply_schema(pool)
    tasks, stop = start_workers(pool, s, build_llm(pool, s), s.worker_count)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    print(f"{s.worker_count} workers running (provider={s.llm_provider}). Ctrl-C to stop.")
    await asyncio.gather(*tasks)
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main())
