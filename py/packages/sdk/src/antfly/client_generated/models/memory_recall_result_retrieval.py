from enum import StrEnum


class MemoryRecallResultRetrieval(StrEnum):
    GRAPH = "graph"
    LEXICAL = "lexical"
    LEXICAL_VECTOR = "lexical_vector"
    PATTERN = "pattern"

    def __str__(self) -> str:
        return str(self.value)
