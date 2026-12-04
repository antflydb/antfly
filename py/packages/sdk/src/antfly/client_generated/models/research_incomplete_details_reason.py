from enum import StrEnum


class ResearchIncompleteDetailsReason(StrEnum):
    CANCELLED = "cancelled"
    CLARIFICATION_REQUIRED = "clarification_required"
    DEADLINE = "deadline"
    MAX_COST_MICRO_USD = "max_cost_micro_usd"
    MAX_LLM_CALLS = "max_llm_calls"
    MAX_ROUNDS = "max_rounds"
    MAX_TOOL_CALLS = "max_tool_calls"
    MAX_TOTAL_TOKENS = "max_total_tokens"
    NO_EVIDENCE = "no_evidence"
    PHASE_LIMIT = "phase_limit"

    def __str__(self) -> str:
        return str(self.value)
