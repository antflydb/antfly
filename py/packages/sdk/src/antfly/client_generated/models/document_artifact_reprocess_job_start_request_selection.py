from enum import StrEnum


class DocumentArtifactReprocessJobStartRequestSelection(StrEnum):
    ALL = "all"
    INCOMPLETE = "incomplete"
    NEEDS_REVIEW = "needs_review"
    PAGE_DIGESTS = "page_digests"

    def __str__(self) -> str:
        return str(self.value)
