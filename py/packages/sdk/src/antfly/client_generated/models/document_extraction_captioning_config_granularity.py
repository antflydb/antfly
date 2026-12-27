from enum import StrEnum


class DocumentExtractionCaptioningConfigGranularity(StrEnum):
    AUTO = "auto"
    PAGE = "page"
    REGION = "region"

    def __str__(self) -> str:
        return str(self.value)
