from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="SimilarQuerySimilar")


@_attrs_define
class SimilarQuerySimilar:
    """
    Attributes:
        index (str): Dense vector index to compare against.
        max_distance (float): Exclusive distance bound in the index's own metric space.
        vector (list[float] | Unset): Query vector. Exactly one of `vector`/`text` is required.
        text (str | Unset): Query text, embedded with the index's embedder. Exactly one of `vector`/`text` is required.
    """

    index: str
    max_distance: float
    vector: list[float] | Unset = UNSET
    text: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        index = self.index

        max_distance = self.max_distance

        vector: list[float] | Unset = UNSET
        if not isinstance(self.vector, Unset):
            vector = self.vector

        text = self.text

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "index": index,
                "max_distance": max_distance,
            }
        )
        if vector is not UNSET:
            field_dict["vector"] = vector
        if text is not UNSET:
            field_dict["text"] = text

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        index = d.pop("index")

        max_distance = d.pop("max_distance")

        vector = cast(list[float], d.pop("vector", UNSET))

        text = d.pop("text", UNSET)

        similar_query_similar = cls(
            index=index,
            max_distance=max_distance,
            vector=vector,
            text=text,
        )

        similar_query_similar.additional_properties = d
        return similar_query_similar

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
