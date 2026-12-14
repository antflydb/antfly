from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define

T = TypeVar("T", bound="MemoryInspectionStateRecallIndexType0")


@_attrs_define
class MemoryInspectionStateRecallIndexType0:
    """
    Attributes:
        ready (bool):
        backfill_complete (bool):
        pending_items (int):
        blocked_items (int):
        counts_truncated (bool):
        last_progress_at (int | None):
    """

    ready: bool
    backfill_complete: bool
    pending_items: int
    blocked_items: int
    counts_truncated: bool
    last_progress_at: int | None

    def to_dict(self) -> dict[str, Any]:
        ready = self.ready

        backfill_complete = self.backfill_complete

        pending_items = self.pending_items

        blocked_items = self.blocked_items

        counts_truncated = self.counts_truncated

        last_progress_at: int | None
        last_progress_at = self.last_progress_at

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "ready": ready,
                "backfill_complete": backfill_complete,
                "pending_items": pending_items,
                "blocked_items": blocked_items,
                "counts_truncated": counts_truncated,
                "last_progress_at": last_progress_at,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        ready = d.pop("ready")

        backfill_complete = d.pop("backfill_complete")

        pending_items = d.pop("pending_items")

        blocked_items = d.pop("blocked_items")

        counts_truncated = d.pop("counts_truncated")

        def _parse_last_progress_at(data: object) -> int | None:
            if data is None:
                return data
            return cast(int | None, data)

        last_progress_at = _parse_last_progress_at(d.pop("last_progress_at"))

        memory_inspection_state_recall_index_type_0 = cls(
            ready=ready,
            backfill_complete=backfill_complete,
            pending_items=pending_items,
            blocked_items=blocked_items,
            counts_truncated=counts_truncated,
            last_progress_at=last_progress_at,
        )

        return memory_inspection_state_recall_index_type_0
