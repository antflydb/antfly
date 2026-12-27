from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="IndexDistanceBounds")


@_attrs_define
class IndexDistanceBounds:
    """Exclusive distance bounds in the dense index's native metric. Supply at least one. When both are set, min_distance
    must be smaller than max_distance.

        Attributes:
            max_distance (float | Unset): Keep only distances strictly below this value. For cosine, 0.30 keeps similarity
                above 0.70.
            min_distance (float | Unset): Keep only distances strictly above this value.
    """

    max_distance: float | Unset = UNSET
    min_distance: float | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        max_distance = self.max_distance

        min_distance = self.min_distance

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if max_distance is not UNSET:
            field_dict["max_distance"] = max_distance
        if min_distance is not UNSET:
            field_dict["min_distance"] = min_distance

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        max_distance = d.pop("max_distance", UNSET)

        min_distance = d.pop("min_distance", UNSET)

        index_distance_bounds = cls(
            max_distance=max_distance,
            min_distance=min_distance,
        )

        return index_distance_bounds
