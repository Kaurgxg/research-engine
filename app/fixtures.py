"""Offline fixtures standing in for the live web (replaced in phase 3 by real search + fetch).
All values are obviously fake placeholders; nothing here is a real pricing claim."""
from __future__ import annotations

from .models import slug

ENTITIES = ["AWS", "Azure", "Google Cloud"]
DIMENSIONS = {
    "free_tier": "What free tier does {e} offer to new startups?",
    "startup_credits": "What startup credit programs does {e} run?",
    "managed_kubernetes": "What managed Kubernetes offering does {e} provide?",
}


def plan_subtasks() -> list[dict]:
    return [{"entity": e, "dimension": d, "question": q.format(e=e),
             "success_criteria": f"At least one official source stating {d} for {e}"}
            for e in ENTITIES for d, q in DIMENSIONS.items()]


def search(entity: str, dimension: str) -> list[dict]:
    s = slug(entity)
    return [{"url": f"https://docs.fixture.test/{s}/{dimension}", "title": f"{entity} docs: {dimension}"},
            {"url": f"https://blog.fixture.test/{s}/{dimension}", "title": f"Blog post on {entity} {dimension}"}]


def fetch(url: str) -> str:
    _, _, host_path = url.partition("://")
    host, _, path = host_path.partition("/")
    s, _, dim = path.partition("/")
    entity = next(e for e in ENTITIES if slug(e) == s)
    value = f"{s}-{dim}-v1"
    if host.startswith("blog.") and entity == "Google Cloud" and dim == "startup_credits":
        value = f"{s}-{dim}-v2"        # planted conflict between an official page and a blog
    return f"[FIXTURE] {entity} {dim}: {value}. Placeholder text for pipeline testing, not real data."
