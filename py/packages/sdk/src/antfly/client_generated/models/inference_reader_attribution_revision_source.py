from enum import StrEnum


class InferenceReaderAttributionRevisionSource(StrEnum):
    CONFIGURED = "configured"
    VERIFIED_INSTALLATION = "verified_installation"

    def __str__(self) -> str:
        return str(self.value)
