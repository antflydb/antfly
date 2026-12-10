from enum import StrEnum


class HierarchyGroupByField(StrEnum):
    VALUE_0 = "_hierarchy.source"
    VALUE_1 = "_hierarchy.unit"

    def __str__(self) -> str:
        return str(self.value)
