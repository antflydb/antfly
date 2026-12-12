from enum import StrEnum


class QueryEvaluationAggregationsAdditionalPropertyScope(StrEnum):
    CANDIDATES = "candidates"
    HITS = "hits"

    def __str__(self) -> str:
        return str(self.value)
