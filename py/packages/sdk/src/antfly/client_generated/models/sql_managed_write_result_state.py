from enum import StrEnum


class SQLManagedWriteResultState(StrEnum):
    COMMITTED = "committed"
    EXPIRED = "expired"
    INTENT_CONFLICT = "intent_conflict"
    PREPARED = "prepared"
    UNKNOWN = "unknown"

    def __str__(self) -> str:
        return str(self.value)
