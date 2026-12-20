from enum import StrEnum


class DocumentExtractionOcrConfigCaptionFormat(StrEnum):
    GROUNDING = "grounding"
    PAGE = "page"
    REGIONS = "regions"

    def __str__(self) -> str:
        return str(self.value)
