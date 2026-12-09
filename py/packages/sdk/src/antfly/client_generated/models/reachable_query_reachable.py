from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.reachable_query_reachable_direction import ReachableQueryReachableDirection
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.reachable_start import ReachableStart


T = TypeVar("T", bound="ReachableQueryReachable")


@_attrs_define
class ReachableQueryReachable:
    """
    Attributes:
        index (str): Graph index to traverse.
        start (ReachableStart):
        edge_types (list[str] | Unset): Edge types to follow. Omit to follow every type.
        direction (ReachableQueryReachableDirection | Unset):  Default: ReachableQueryReachableDirection.OUT.
        max_depth (int | Unset):  Default: 1.
        include_start (bool | Unset): Whether `start.keys` themselves count as matches. Default: False.
    """

    index: str
    start: ReachableStart
    edge_types: list[str] | Unset = UNSET
    direction: ReachableQueryReachableDirection | Unset = ReachableQueryReachableDirection.OUT
    max_depth: int | Unset = 1
    include_start: bool | Unset = False
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        index = self.index

        start = self.start.to_dict()

        edge_types: list[str] | Unset = UNSET
        if not isinstance(self.edge_types, Unset):
            edge_types = self.edge_types

        direction: str | Unset = UNSET
        if not isinstance(self.direction, Unset):
            direction = self.direction.value

        max_depth = self.max_depth

        include_start = self.include_start

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "index": index,
                "start": start,
            }
        )
        if edge_types is not UNSET:
            field_dict["edge_types"] = edge_types
        if direction is not UNSET:
            field_dict["direction"] = direction
        if max_depth is not UNSET:
            field_dict["max_depth"] = max_depth
        if include_start is not UNSET:
            field_dict["include_start"] = include_start

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.reachable_start import ReachableStart

        d = dict(src_dict)
        index = d.pop("index")

        start = ReachableStart.from_dict(d.pop("start"))

        edge_types = cast(list[str], d.pop("edge_types", UNSET))

        _direction = d.pop("direction", UNSET)
        direction: ReachableQueryReachableDirection | Unset
        if isinstance(_direction, Unset):
            direction = UNSET
        else:
            direction = ReachableQueryReachableDirection(_direction)

        max_depth = d.pop("max_depth", UNSET)

        include_start = d.pop("include_start", UNSET)

        reachable_query_reachable = cls(
            index=index,
            start=start,
            edge_types=edge_types,
            direction=direction,
            max_depth=max_depth,
            include_start=include_start,
        )

        reachable_query_reachable.additional_properties = d
        return reachable_query_reachable

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> Any:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: Any) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
