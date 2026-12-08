"""Agent: answers a question with tool use under a time and tool-call budget.

Independent of FastAPI, so it can run in the API Lambda or, if needed later,
in an asynchronous worker.
"""

from dataclasses import dataclass, field

from trialradar.clients.ports import LLMProvider


@dataclass(frozen=True, slots=True)
class AgentAnswer:
    answer: str
    cited_nct_ids: list[str] = field(default_factory=list)
    truncated: bool = False  # True when the budget ran out before a full answer


async def run_agent(
    question: str,
    *,
    llm: LLMProvider,
    time_budget_seconds: float,
    max_tool_calls: int,
) -> AgentAnswer:
    """Tool-use loop over Bedrock Converse.

    Tools: search_trials, get_trial, list_versions (see tools.py).
    Stops when the model answers, the tool-call limit is reached, or the time
    budget runs out (asyncio.timeout). Independent tool calls may run concurrently.
    Every answer must cite NCT IDs that exist in the database.
    """
    raise NotImplementedError
