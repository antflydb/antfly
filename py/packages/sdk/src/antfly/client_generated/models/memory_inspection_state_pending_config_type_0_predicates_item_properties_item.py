from enum import StrEnum


class MemoryInspectionStatePendingConfigType0PredicatesItemPropertiesItem(StrEnum):
    SYMMETRIC = "symmetric"
    TRANSITIVE = "transitive"

    def __str__(self) -> str:
        return str(self.value)
