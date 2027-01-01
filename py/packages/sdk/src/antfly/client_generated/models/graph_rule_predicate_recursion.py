from enum import StrEnum


class GraphRulePredicateRecursion(StrEnum):
    GENERAL = "general"
    LINEAR = "linear"
    NONE = "none"

    def __str__(self) -> str:
        return str(self.value)
