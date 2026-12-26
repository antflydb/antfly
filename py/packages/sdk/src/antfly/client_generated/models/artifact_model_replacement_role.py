from enum import StrEnum


class ArtifactModelReplacementRole(StrEnum):
    CAPTIONER = "captioner"
    CLASSIFIER = "classifier"
    DETECTOR = "detector"
    EXTRACTOR = "extractor"
    GENERATOR = "generator"
    READER = "reader"
    RECOVERY = "recovery"
    REVIEWER = "reviewer"
    TRANSCRIBER = "transcriber"

    def __str__(self) -> str:
        return str(self.value)
