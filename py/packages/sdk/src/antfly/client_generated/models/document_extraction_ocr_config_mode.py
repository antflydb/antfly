from enum import StrEnum


class DocumentExtractionOcrConfigMode(StrEnum):
    ALWAYS = "always"
    AUTO = "auto"
    VISUAL_DESCRIPTIONS = "visual_descriptions"

    def __str__(self) -> str:
        return str(self.value)
