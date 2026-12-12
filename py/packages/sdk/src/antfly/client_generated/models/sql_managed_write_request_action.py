from enum import StrEnum


class SQLManagedWriteRequestAction(StrEnum):
    EXECUTE = "execute"
    OBSERVE = "observe"
    PREPARE = "prepare"

    def __str__(self) -> str:
        return str(self.value)
