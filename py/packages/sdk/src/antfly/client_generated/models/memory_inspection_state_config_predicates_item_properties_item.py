from enum import StrEnum


class MemoryInspectionStateConfigPredicatesItemPropertiesItem(StrEnum):
    SYMMETRIC = "symmetric"
    TRANSITIVE = "transitive"

    def __str__(self) -> str:
        return str(self.value)
