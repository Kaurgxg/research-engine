"""Typed contracts between the orchestrator, agents and LLM. Everything crossing a boundary is a Pydantic model."""
from __future__ import annotations

import re

from pydantic import BaseModel, Field, model_validator


def slug(s: str) -> str:
    return re.sub(r"[^a-z0-9]+", "_", s.lower()).strip("_")


class Budget(BaseModel):
    max_llm_calls: int = Field(200, ge=0)
    max_searches: int = Field(40, ge=0)
    max_fetches: int = Field(100, ge=0)
    max_seconds: int = Field(1800, ge=1)


# ---- Planner ----------------------------------------------------------------------------
class SubTask(BaseModel):
    entity: str = Field(min_length=1)
    dimension: str = Field(pattern=r"^[a-z0-9_]+$")
    question: str
    success_criteria: str

    @property
    def key(self) -> str:
        return f"{slug(self.entity)}_{self.dimension}"


class ResearchPlan(BaseModel):
    subtasks: list[SubTask] = Field(min_length=1, max_length=24)   # cap enforced in code, not by the model

    @model_validator(mode="after")
    def unique_keys(self):
        keys = [s.key for s in self.subtasks]
        if len(keys) != len(set(keys)):
            raise ValueError("duplicate (entity, dimension) subtasks")
        return self


# ---- Orchestrator -----------------------------------------------------------------------
class TaskSpec(BaseModel):
    key: str
    type: str
    depends_on: list[str] = []
    input: dict = {}
    optional: bool = False
    allow_failed_deps: bool = False
    max_attempts: int = 3


class TaskResult(BaseModel):
    output: dict = {}
    spawn: list[TaskSpec] = []


# ---- Extraction / verification / writing ------------------------------------------------
class ExtractedClaim(BaseModel):
    entity: str
    attribute: str = Field(pattern=r"^[a-z0-9_]+$")
    value: str
    unit: str | None = None
    quote: str = Field(min_length=8, description="Verbatim text from the chunk that supports the claim")
    confidence: float = Field(0.5, ge=0, le=1)


class ClaimExtraction(BaseModel):
    claims: list[ExtractedClaim] = []


class Entailment(BaseModel):
    verdict: str = Field(pattern=r"^(supports|contradicts|neutral)$")
    note: str = ""


class ReportParagraph(BaseModel):
    text: str = Field(min_length=1)
    claim_ids: list[str]


class ReportSection(BaseModel):
    heading: str
    paragraphs: list[ReportParagraph]


class ReportDraft(BaseModel):
    sections: list[ReportSection] = Field(min_length=1)


# ---- API --------------------------------------------------------------------------------
class RunCreate(BaseModel):
    question: str = Field(min_length=10, max_length=2000)
    budget: Budget = Budget()
