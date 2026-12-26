from enum import StrEnum


class SQLManagedWriteResultOutcome(StrEnum):
    APPLIED = "applied"
    DUPLICATE_KEY = "duplicate_key"
    NO_MATCH = "no_match"
    VALUE_TOO_LARGE = "value_too_large"
    VERSION_CONFLICT = "version_conflict"

    def __str__(self) -> str:
        return str(self.value)
