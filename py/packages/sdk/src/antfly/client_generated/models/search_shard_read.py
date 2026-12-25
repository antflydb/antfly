from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.search_read_freshness import SearchReadFreshness
    from ..models.search_read_observation import SearchReadObservation


T = TypeVar("T", bound="SearchShardRead")


@_attrs_define
class SearchShardRead:
    """
    Attributes:
        group_id (int):
        consistency (SearchReadObservation):
        freshness (SearchReadFreshness):
    """

    group_id: int
    consistency: SearchReadObservation
    freshness: SearchReadFreshness
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        group_id = self.group_id

        consistency = self.consistency.to_dict()

        freshness = self.freshness.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "group_id": group_id,
                "consistency": consistency,
                "freshness": freshness,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.search_read_freshness import SearchReadFreshness
        from ..models.search_read_observation import SearchReadObservation

        d = dict(src_dict)
        group_id = d.pop("group_id")

        consistency = SearchReadObservation.from_dict(d.pop("consistency"))

        freshness = SearchReadFreshness.from_dict(d.pop("freshness"))

        search_shard_read = cls(
            group_id=group_id,
            consistency=consistency,
            freshness=freshness,
        )

        search_shard_read.additional_properties = d
        return search_shard_read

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
