from enum import StrEnum


class QuerySourceFusionMethod(StrEnum):
    RRF = "rrf"

    def __str__(self) -> str:
        return str(self.value)
