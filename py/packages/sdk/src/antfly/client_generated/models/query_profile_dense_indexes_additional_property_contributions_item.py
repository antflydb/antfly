from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="QueryProfileDenseIndexesAdditionalPropertyContributionsItem")


@_attrs_define
class QueryProfileDenseIndexesAdditionalPropertyContributionsItem:
    """
    Attributes:
        position (int): One-based position on the returned page.
        rank (int): One-based rank within this list before fusion.
        score (float): Raw score in the list.
        contribution (float): Weighted score added by this list before reranking.
    """

    position: int
    rank: int
    score: float
    contribution: float
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        position = self.position

        rank = self.rank

        score = self.score

        contribution = self.contribution

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "position": position,
                "rank": rank,
                "score": score,
                "contribution": contribution,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        position = d.pop("position")

        rank = d.pop("rank")

        score = d.pop("score")

        contribution = d.pop("contribution")

        query_profile_dense_indexes_additional_property_contributions_item = cls(
            position=position,
            rank=rank,
            score=score,
            contribution=contribution,
        )

        query_profile_dense_indexes_additional_property_contributions_item.additional_properties = d
        return query_profile_dense_indexes_additional_property_contributions_item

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
