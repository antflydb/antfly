from enum import StrEnum


class DeciderConfigLocation(StrEnum):
    EU = "eu"
    GLOBAL = "global"
    US = "us"

    def __str__(self) -> str:
        return str(self.value)
