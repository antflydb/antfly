from enum import StrEnum


class InferenceDocumentMarkupBlockKind(StrEnum):
    CODE = "code"
    HEADING = "heading"
    LIST = "list"
    PARAGRAPH = "paragraph"
    TABLE = "table"

    def __str__(self) -> str:
        return str(self.value)
