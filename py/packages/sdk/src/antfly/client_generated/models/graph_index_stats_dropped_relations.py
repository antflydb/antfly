from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="GraphIndexStatsDroppedRelations")


@_attrs_define
class GraphIndexStatsDroppedRelations:
    """Cumulative relation skips during materialization since each shard opened its graph index. Replays may repeat a skip
    or later resolve it. Each skipped relation counts once at its first failing endpoint.

        Attributes:
            unmatched (int | Unset): Endpoint has no matching mention or usable document reference.
            ambiguous (int | Unset): Repeated mention text without a unique exact span match.
            unresolved (int | Unset): Matched mention awaiting a canonical document identity.
    """

    unmatched: int | Unset = UNSET
    ambiguous: int | Unset = UNSET
    unresolved: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        unmatched = self.unmatched

        ambiguous = self.ambiguous

        unresolved = self.unresolved

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if unmatched is not UNSET:
            field_dict["unmatched"] = unmatched
        if ambiguous is not UNSET:
            field_dict["ambiguous"] = ambiguous
        if unresolved is not UNSET:
            field_dict["unresolved"] = unresolved

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        unmatched = d.pop("unmatched", UNSET)

        ambiguous = d.pop("ambiguous", UNSET)

        unresolved = d.pop("unresolved", UNSET)

        graph_index_stats_dropped_relations = cls(
            unmatched=unmatched,
            ambiguous=ambiguous,
            unresolved=unresolved,
        )

        graph_index_stats_dropped_relations.additional_properties = d
        return graph_index_stats_dropped_relations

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
