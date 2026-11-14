"""Run one research question end to end in-process and print the report:  python -m scripts.demo "your question" """
import asyncio
import sys

from app.config import Settings
from app.db import apply_schema, create_pool
from app.llm import build_llm
from app.models import Budget
from app.orchestrator import queue
from app.orchestrator.worker import start_workers, stop_workers

Q = "Compare the current cloud infrastructure offerings of AWS, Azure and Google Cloud for a startup."


async def main(question: str) -> None:
    s = Settings.from_env()
    pool = await create_pool(s.database_url)
    await apply_schema(pool)
    tasks, stop = start_workers(pool, s, build_llm(pool, s), s.worker_count)
    run_id = await queue.create_run(pool, question, Budget())
    print(f"run {run_id} started (provider={s.llm_provider})")
    while (await pool.fetchval("SELECT status FROM runs WHERE id=$1", run_id)) == "running":
        await asyncio.sleep(0.5)
    await stop_workers(tasks, stop)

    run = await pool.fetchrow("SELECT status, usage FROM runs WHERE id=$1", run_id)
    print(f"\nstatus: {run['status']}   usage: {run['usage']}\n")
    for sec in await pool.fetch("SELECT heading, paragraphs FROM report_sections WHERE run_id=$1 ORDER BY position", run_id):
        print(f"## {sec['heading']}")
        for p in sec["paragraphs"]:
            print(f"  - {p['text']}  {[c[:8] for c in p['claim_ids']]}")
    for r in await pool.fetch("SELECT status, count(*) n FROM claims WHERE run_id=$1 GROUP BY status", run_id):
        print(f"claims {r['status']}: {r['n']}")
    await pool.close()


if __name__ == "__main__":
    asyncio.run(main(" ".join(sys.argv[1:]) or Q))
