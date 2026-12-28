from enum import StrEnum


class ModelReprocessOptionsSelection(StrEnum):
    ALL = "all"
    INCOMPLETE = "incomplete"
    NEEDS_REVIEW = "needs_review"
    NONE = "none"
    PREVIOUS_MODEL = "previous_model"

    def __str__(self) -> str:
        return str(self.value)
