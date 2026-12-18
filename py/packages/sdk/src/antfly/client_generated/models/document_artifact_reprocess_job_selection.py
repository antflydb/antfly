from enum import StrEnum


class DocumentArtifactReprocessJobSelection(StrEnum):
    ALL = "all"
    INCOMPLETE = "incomplete"
    NEEDS_REVIEW = "needs_review"

    def __str__(self) -> str:
        return str(self.value)
