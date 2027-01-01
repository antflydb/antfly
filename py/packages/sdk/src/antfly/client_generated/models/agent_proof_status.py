from enum import StrEnum


class AgentProofStatus(StrEnum):
    INCOMPLETE = "incomplete"
    NOT_PROVEN = "not_proven"
    PROVEN = "proven"

    def __str__(self) -> str:
        return str(self.value)
