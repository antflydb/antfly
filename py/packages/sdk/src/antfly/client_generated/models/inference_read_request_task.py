from enum import StrEnum


class InferenceReadRequestTask(StrEnum):
    DETECT = "detect"
    READ = "read"

    def __str__(self) -> str:
        return str(self.value)
