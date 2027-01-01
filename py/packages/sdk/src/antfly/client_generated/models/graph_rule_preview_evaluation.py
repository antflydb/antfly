from enum import StrEnum


class GraphRulePreviewEvaluation(StrEnum):
    FIXPOINT_REQUIRED = "fixpoint_required"
    QUERY_TIME = "query_time"

    def __str__(self) -> str:
        return str(self.value)
