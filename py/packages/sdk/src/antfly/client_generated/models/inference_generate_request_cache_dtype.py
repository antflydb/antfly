from enum import StrEnum


class InferenceGenerateRequestCacheDtype(StrEnum):
    F16 = "f16"
    F32 = "f32"
    FP8 = "fp8"
    INT4 = "int4"
    INT8 = "int8"
    POLAR4 = "polar4"
    TURBO3 = "turbo3"

    def __str__(self) -> str:
        return str(self.value)
