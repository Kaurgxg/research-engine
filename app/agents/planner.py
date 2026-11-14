from ..models import ResearchPlan, TaskResult, TaskSpec
from ..orchestrator.registry import handler

SYSTEM = "You are a research planner. Decompose the question into narrow, independently researchable subtasks."


def build_dag(plan: ResearchPlan) -> list[TaskSpec]:
    """Deterministic fan-out/fan-in. The model proposes subtasks; code decides the structure."""
    specs: list[TaskSpec] = []
    extract_keys = []
    for st in plan.subtasks:
        k, inp = st.key, {"subtask": st.model_dump()}
        specs += [
            TaskSpec(key=f"discover:{k}", type="discover", input=inp),
            TaskSpec(key=f"ingest:{k}", type="ingest", input=inp, depends_on=[f"discover:{k}"]),
            TaskSpec(key=f"extract:{k}", type="extract", input=inp, depends_on=[f"ingest:{k}"]),
        ]
        extract_keys.append(f"extract:{k}")
    specs += [
        # Join tolerates failed branches: one unreachable pricing page must not kill the run.
        TaskSpec(key="analyze", type="analyze", depends_on=extract_keys, allow_failed_deps=True),
        TaskSpec(key="verify", type="verify", depends_on=["analyze"]),
        TaskSpec(key="contradict", type="contradict", depends_on=["verify"]),
        TaskSpec(key="write", type="write", depends_on=["contradict"]),
    ]
    return specs


@handler("plan")
async def plan(ctx):
    prompt = f"Research question: {ctx.task['input']['question']}\nReturn subtasks as (entity, dimension) pairs."
    if ctx.task.get("last_error"):  # schema-failure retry: feed the validation error back to the model
        prompt += f"\n\nYour previous output was rejected: {ctx.task['last_error']}\nFix it."
    result = await ctx.llm.structured(ctx, system=SYSTEM, prompt=prompt, schema=ResearchPlan)
    return TaskResult(output=result.model_dump(), spawn=build_dag(result))
