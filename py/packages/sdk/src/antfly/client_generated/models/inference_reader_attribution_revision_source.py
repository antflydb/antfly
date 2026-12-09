from enum import StrEnum


class InferenceReaderAttributionRevisionSource(StrEnum):
    CONFIGURED = "configured"

    def __str__(self) -> str:
        return str(self.value)
