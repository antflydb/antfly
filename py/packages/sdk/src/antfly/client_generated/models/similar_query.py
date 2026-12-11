from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.similar_query_similar import SimilarQuerySimilar


T = TypeVar("T", bound="SimilarQuery")


@_attrs_define
class SimilarQuery:
    """Membership predicate: a document matches iff its embedding in `index` is strictly closer than `max_distance` to the
    query vector (exact range semantics, not top-k). `text` is embedded with the index's own embedder at admission;
    storage only ever sees `vector`.

        Attributes:
            similar (SimilarQuerySimilar):
            boost (float | None | Unset): A floating-point number used to decrease or increase the relevance scores of a
                query.
    """

    similar: SimilarQuerySimilar
    boost: float | None | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        similar = self.similar.to_dict()

        boost: float | None | Unset
        if isinstance(self.boost, Unset):
            boost = UNSET
        else:
            boost = self.boost

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "similar": similar,
            }
        )
        if boost is not UNSET:
            field_dict["boost"] = boost

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.similar_query_similar import SimilarQuerySimilar

        d = dict(src_dict)
        similar = SimilarQuerySimilar.from_dict(d.pop("similar"))

        def _parse_boost(data: object) -> float | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            return cast(float | None | Unset, data)

        boost = _parse_boost(d.pop("boost", UNSET))

        similar_query = cls(
            similar=similar,
            boost=boost,
        )

        similar_query.additional_properties = d
        return similar_query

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
