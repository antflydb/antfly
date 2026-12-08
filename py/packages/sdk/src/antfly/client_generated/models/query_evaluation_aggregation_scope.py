from enum import StrEnum


class QueryEvaluationAggregationScope(StrEnum):
    ACCEPTED = "accepted"
    EVALUATED = "evaluated"

    def __str__(self) -> str:
        return str(self.value)
