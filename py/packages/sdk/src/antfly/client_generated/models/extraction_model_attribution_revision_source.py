from enum import StrEnum


class ExtractionModelAttributionRevisionSource(StrEnum):
    CONFIGURED = "configured"
    USER_DECLARED = "user_declared"
    VERIFIED_INSTALLATION = "verified_installation"

    def __str__(self) -> str:
        return str(self.value)
