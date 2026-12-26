from enum import StrEnum


class RestoreJobResultDurability(StrEnum):
    DURABLE = "durable"
    PENDING = "pending"

    def __str__(self) -> str:
        return str(self.value)
