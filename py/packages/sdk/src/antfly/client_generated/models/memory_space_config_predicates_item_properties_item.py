from enum import StrEnum


class MemorySpaceConfigPredicatesItemPropertiesItem(StrEnum):
    SYMMETRIC = "symmetric"
    TRANSITIVE = "transitive"

    def __str__(self) -> str:
        return str(self.value)
