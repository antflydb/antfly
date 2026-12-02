from enum import StrEnum


class RetainedQuerySnapshotUnavailableErrorError(StrEnum):
    RETAINED_QUERY_SNAPSHOT_UNAVAILABLE = "retained_query_snapshot_unavailable"

    def __str__(self) -> str:
        return str(self.value)
