from enum import StrEnum


class GraphConstraintWriteErrorCode(StrEnum):
    GRAPH_CONSTRAINT_CAPACITY = "graph_constraint_capacity"
    GRAPH_CONSTRAINT_NOT_READY = "graph_constraint_not_ready"
    GRAPH_CYCLE = "graph_cycle"

    def __str__(self) -> str:
        return str(self.value)
