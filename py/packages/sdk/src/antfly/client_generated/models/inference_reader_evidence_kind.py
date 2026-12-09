from enum import StrEnum


class InferenceReaderEvidenceKind(StrEnum):
    INDEPENDENT_READER = "independent_reader"
    NATIVE_TEXT = "native_text"

    def __str__(self) -> str:
        return str(self.value)
