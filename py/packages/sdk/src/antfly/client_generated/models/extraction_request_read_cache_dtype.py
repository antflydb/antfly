from enum import StrEnum


class ExtractionRequestReadCacheDtype(StrEnum):
    F16 = "f16"
    POLAR4 = "polar4"
    TURBO3 = "turbo3"

    def __str__(self) -> str:
        return str(self.value)
