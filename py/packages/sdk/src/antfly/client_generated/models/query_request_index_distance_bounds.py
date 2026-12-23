from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.index_distance_bounds import IndexDistanceBounds


T = TypeVar("T", bound="QueryRequestIndexDistanceBounds")


@_attrs_define
class QueryRequestIndexDistanceBounds:
    """Bounds keyed by selected dense index name for semantic_search or embeddings.
    Apply before grouping, ranking and fusion. Unlisted indexes remain unbounded.
    Cannot be combined with distance_under or distance_over.
    With retrievers, set max_distance or min_distance directly on each semantic retriever instead.

        Example:
            {'video_visual_vectors_v2': {'max_distance': 0.3}}

    """

    additional_properties: dict[str, IndexDistanceBounds] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:

        field_dict: dict[str, Any] = {}
        for prop_name, prop in self.additional_properties.items():
            field_dict[prop_name] = prop.to_dict()

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.index_distance_bounds import IndexDistanceBounds

        d = dict(src_dict)
        query_request_index_distance_bounds = cls()

        additional_properties = {}
        for prop_name, prop_dict in d.items():
            additional_property = IndexDistanceBounds.from_dict(prop_dict)

            additional_properties[prop_name] = additional_property

        query_request_index_distance_bounds.additional_properties = additional_properties
        return query_request_index_distance_bounds

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> IndexDistanceBounds:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: IndexDistanceBounds) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
