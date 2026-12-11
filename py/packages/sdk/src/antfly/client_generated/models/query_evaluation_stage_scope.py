from enum import StrEnum


class QueryEvaluationStageScope(StrEnum):
    CANDIDATES = "candidates"
    MATCHES = "matches"

    def __str__(self) -> str:
        return str(self.value)
