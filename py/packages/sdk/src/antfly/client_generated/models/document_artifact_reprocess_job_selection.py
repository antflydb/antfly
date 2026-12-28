from enum import StrEnum


class DocumentArtifactReprocessJobSelection(StrEnum):
    ALL = "all"
    INCOMPLETE = "incomplete"
    NEEDS_REVIEW = "needs_review"
    PAGE_DIGESTS = "page_digests"
    PREVIOUS_MODEL = "previous_model"

    def __str__(self) -> str:
        return str(self.value)
