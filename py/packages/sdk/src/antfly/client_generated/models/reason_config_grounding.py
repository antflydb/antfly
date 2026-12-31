from enum import StrEnum


class ReasonConfigGrounding(StrEnum):
    CATALOG = "catalog"
    SEARCH = "search"

    def __str__(self) -> str:
        return str(self.value)
