from enum import StrEnum


class AgentRoleUsageRole(StrEnum):
    CLASSIFICATION = "classification"
    GENERATION = "generation"
    OTHER = "other"
    PLANNER = "planner"
    QUERY_BUILDER = "query_builder"
    REFLECTION = "reflection"
    SUMMARY = "summary"
    TOOL_LOOP = "tool_loop"
    VERIFIER = "verifier"
    WRITER = "writer"

    def __str__(self) -> str:
        return str(self.value)
