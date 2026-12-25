from enum import StrEnum


class SearchReadRequirementMode(StrEnum):
    AT_LEAST = "at_least"
    PUBLISHED = "published"
    SNAPSHOT = "snapshot"

    def __str__(self) -> str:
        return str(self.value)
