from enum import StrEnum


class DocumentExtractionCaptioningConfigSelection(StrEnum):
    ALL = "all"
    AUTO = "auto"
    EXPLICIT = "explicit"

    def __str__(self) -> str:
        return str(self.value)
