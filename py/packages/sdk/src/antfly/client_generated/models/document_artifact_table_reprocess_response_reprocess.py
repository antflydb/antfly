from enum import StrEnum


class DocumentArtifactTableReprocessResponseReprocess(StrEnum):
    PREVIEW = "preview"
    TRIGGERED = "triggered"

    def __str__(self) -> str:
        return str(self.value)
