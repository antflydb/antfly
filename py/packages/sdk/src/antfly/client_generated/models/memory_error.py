from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="MemoryError_")


@_attrs_define
class MemoryError_:
    """
    Attributes:
        code (str):
        error (str):
        retryable (bool):
        evidence_id (str | Unset):
        detector (str | Unset):
    """

    code: str
    error: str
    retryable: bool
    evidence_id: str | Unset = UNSET
    detector: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        code = self.code

        error = self.error

        retryable = self.retryable

        evidence_id = self.evidence_id

        detector = self.detector

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "code": code,
                "error": error,
                "retryable": retryable,
            }
        )
        if evidence_id is not UNSET:
            field_dict["evidence_id"] = evidence_id
        if detector is not UNSET:
            field_dict["detector"] = detector

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        code = d.pop("code")

        error = d.pop("error")

        retryable = d.pop("retryable")

        evidence_id = d.pop("evidence_id", UNSET)

        detector = d.pop("detector", UNSET)

        memory_error = cls(
            code=code,
            error=error,
            retryable=retryable,
            evidence_id=evidence_id,
            detector=detector,
        )

        memory_error.additional_properties = d
        return memory_error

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
