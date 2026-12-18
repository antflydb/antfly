from enum import StrEnum


class DocumentArtifactReprocessJobStartRequestReasonsItem(StrEnum):
    FOOTER_ONLY = "footer_only"
    GARBLED_TEXT = "garbled_text"
    IDENTIFIER_DISAGREEMENT = "identifier_disagreement"
    IDENTIFIER_UNVERIFIED = "identifier_unverified"
    LOW_CONFIDENCE = "low_confidence"
    REDACTION_MARKER = "redaction_marker"
    TABLE_FRAGMENT = "table_fragment"
    UNCOVERED_TEXT_REGIONS = "uncovered_text_regions"

    def __str__(self) -> str:
        return str(self.value)
