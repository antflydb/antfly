from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.query_profile_dense_indexes_additional_property_contributions_item import (
        QueryProfileDenseIndexesAdditionalPropertyContributionsItem,
    )


T = TypeVar("T", bound="QueryProfileDenseIndexesAdditionalProperty")


@_attrs_define
class QueryProfileDenseIndexesAdditionalProperty:
    """
    Attributes:
        k (int | Unset):
        max_distance (float | Unset):
        min_distance (float | Unset):
        page_hits (int | Unset):
        contributions (list[QueryProfileDenseIndexesAdditionalPropertyContributionsItem] | Unset): Dense list
            contributions recorded at fusion for hits on this page. Omitted when fusion details are unavailable.
    """

    k: int | Unset = UNSET
    max_distance: float | Unset = UNSET
    min_distance: float | Unset = UNSET
    page_hits: int | Unset = UNSET
    contributions: list[QueryProfileDenseIndexesAdditionalPropertyContributionsItem] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        k = self.k

        max_distance = self.max_distance

        min_distance = self.min_distance

        page_hits = self.page_hits

        contributions: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.contributions, Unset):
            contributions = []
            for contributions_item_data in self.contributions:
                contributions_item = contributions_item_data.to_dict()
                contributions.append(contributions_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if k is not UNSET:
            field_dict["k"] = k
        if max_distance is not UNSET:
            field_dict["max_distance"] = max_distance
        if min_distance is not UNSET:
            field_dict["min_distance"] = min_distance
        if page_hits is not UNSET:
            field_dict["page_hits"] = page_hits
        if contributions is not UNSET:
            field_dict["contributions"] = contributions

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_profile_dense_indexes_additional_property_contributions_item import (
            QueryProfileDenseIndexesAdditionalPropertyContributionsItem,
        )

        d = dict(src_dict)
        k = d.pop("k", UNSET)

        max_distance = d.pop("max_distance", UNSET)

        min_distance = d.pop("min_distance", UNSET)

        page_hits = d.pop("page_hits", UNSET)

        _contributions = d.pop("contributions", UNSET)
        contributions: list[QueryProfileDenseIndexesAdditionalPropertyContributionsItem] | Unset = UNSET
        if _contributions is not UNSET:
            contributions = []
            for contributions_item_data in _contributions:
                contributions_item = QueryProfileDenseIndexesAdditionalPropertyContributionsItem.from_dict(
                    contributions_item_data
                )

                contributions.append(contributions_item)

        query_profile_dense_indexes_additional_property = cls(
            k=k,
            max_distance=max_distance,
            min_distance=min_distance,
            page_hits=page_hits,
            contributions=contributions,
        )

        query_profile_dense_indexes_additional_property.additional_properties = d
        return query_profile_dense_indexes_additional_property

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
