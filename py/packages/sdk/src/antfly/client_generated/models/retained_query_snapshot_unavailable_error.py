from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.retained_query_snapshot_unavailable_error_error import RetainedQuerySnapshotUnavailableErrorError

T = TypeVar("T", bound="RetainedQuerySnapshotUnavailableError")


@_attrs_define
class RetainedQuerySnapshotUnavailableError:
    """The retained snapshot can no longer serve this continuation. Restart the scan without its snapshot or cursor.

    Attributes:
        error (RetainedQuerySnapshotUnavailableErrorError):
    """

    error: RetainedQuerySnapshotUnavailableErrorError

    def to_dict(self) -> dict[str, Any]:
        error = self.error.value

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "error": error,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        error = RetainedQuerySnapshotUnavailableErrorError(d.pop("error"))

        retained_query_snapshot_unavailable_error = cls(
            error=error,
        )

        return retained_query_snapshot_unavailable_error
