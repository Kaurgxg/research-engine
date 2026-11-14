"""Deterministic offline provider so the whole pipeline runs (and is testable) for $0.

It is the ONLY fake piece of the LLM path: prompts, schemas, validation, caching, budgets all run for real.
Responders parse the prompt the same way a real model would read it.
"""
from __future__ import annotations

import json
import re

from .. import fixtures
from .providers import LLMResult

FIXTURE_RE = re.compile(r"\[FIXTURE\] (?P<entity>.+?) (?P<dim>[a-z_0-9]+): (?P<value>[^\s.]+)\.")
CLAIM_LINE_RE = re.compile(r"\[claim:(?P<id>[0-9a-f-]{36})\] (?P<entity>.+?) \| (?P<attr>\S+) = (?P<value>.+?) \[(?P<status>\w+)\]")


def _plan(prompt: str) -> dict:
    return {"subtasks": fixtures.plan_subtasks()}


def _extraction(prompt: str) -> dict:
    claims = []
    m = FIXTURE_RE.search(prompt)
    if m:
        claims.append({"entity": m["entity"], "attribute": m["dim"], "value": m["value"],
                       "quote": m.group(0), "confidence": 0.9})
    # Planted failure: a hallucinated quote that does not appear in the chunk. Verification must reject it.
    if m and m["entity"] == "Azure" and m["dim"] == "managed_kubernetes" and "blog.fixture.test" in prompt:
        claims.append({"entity": "Azure", "attribute": "sla_uptime", "value": "99.99",
                       "quote": "Azure guarantees 99.99% uptime for the control plane", "confidence": 0.8})
    return {"claims": claims}


def _entailment(prompt: str) -> dict:
    claim = re.search(r"CLAIM: .+? \| .+? = (.+)", prompt)
    quote = re.search(r"QUOTE: (.+)", prompt)
    ok = bool(claim and quote and claim.group(1).strip().lower() in quote.group(1).lower())
    return {"verdict": "supports" if ok else "neutral", "note": "fake judge: value appears in quote" if ok else "value not in quote"}


def _report(prompt: str) -> dict:
    by_attr: dict[str, list[dict]] = {}
    for m in CLAIM_LINE_RE.finditer(prompt):
        by_attr.setdefault(m["attr"], []).append(m.groupdict())
    sections = []
    for attr, items in by_attr.items():
        paras = [{"text": f"{i['entity']}: {i['value']}" + (" (sources disagree)" if i["status"] == "contested" else ""),
                  "claim_ids": [i["id"]]} for i in items]
        sections.append({"heading": attr.replace("_", " ").title(), "paragraphs": paras})
    return {"sections": sections or [{"heading": "No findings", "paragraphs": []}]}


RESPONDERS = {"ResearchPlan": _plan, "ClaimExtraction": _extraction, "Entailment": _entailment, "ReportDraft": _report}


class FakeProvider:
    name, model = "fake", "fake-1"

    async def generate(self, system, prompt, schema_name, json_schema) -> LLMResult:
        out = json.dumps(RESPONDERS[schema_name](prompt))
        return LLMResult(out, len(prompt) // 4, len(out) // 4)
