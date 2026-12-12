from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.memory_join_result_matches_item import MemoryJoinResultMatchesItem
    from ..models.memory_join_result_result import MemoryJoinResultResult
    from ..models.memory_record_page import MemoryRecordPage


T = TypeVar("T", bound="MemoryJoinResult")


@_attrs_define
class MemoryJoinResult:
    """
    Attributes:
        claims (MemoryRecordPage):
        result (MemoryJoinResultResult):
        matches (list[MemoryJoinResultMatchesItem]):
    """

    claims: MemoryRecordPage
    result: MemoryJoinResultResult
    matches: list[MemoryJoinResultMatchesItem]
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        claims = self.claims.to_dict()

        result = self.result.to_dict()

        matches = []
        for matches_item_data in self.matches:
            matches_item = matches_item_data.to_dict()
            matches.append(matches_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "claims": claims,
                "result": result,
                "matches": matches,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_join_result_matches_item import MemoryJoinResultMatchesItem
        from ..models.memory_join_result_result import MemoryJoinResultResult
        from ..models.memory_record_page import MemoryRecordPage

        d = dict(src_dict)
        claims = MemoryRecordPage.from_dict(d.pop("claims"))

        result = MemoryJoinResultResult.from_dict(d.pop("result"))

        matches = []
        _matches = d.pop("matches")
        for matches_item_data in _matches:
            matches_item = MemoryJoinResultMatchesItem.from_dict(matches_item_data)

            matches.append(matches_item)

        memory_join_result = cls(
            claims=claims,
            result=result,
            matches=matches,
        )

        memory_join_result.additional_properties = d
        return memory_join_result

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
