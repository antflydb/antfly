from enum import StrEnum


class GraphRulePredicateOrigin(StrEnum):
    DERIVED = "derived"
    STORED = "stored"

    def __str__(self) -> str:
        return str(self.value)
