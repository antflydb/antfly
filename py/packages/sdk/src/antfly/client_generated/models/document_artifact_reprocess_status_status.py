from enum import StrEnum


class DocumentArtifactReprocessStatusStatus(StrEnum):
    FAILED = "failed"
    PENDING = "pending"
    PUBLISHED = "published"
    SUPERSEDED = "superseded"
    UNVERIFIED = "unverified"

    def __str__(self) -> str:
        return str(self.value)
