from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.graph_constraint_write_error_code import GraphConstraintWriteErrorCode

T = TypeVar("T", bound="GraphConstraintWriteError")


@_attrs_define
class GraphConstraintWriteError:
    """The graph authority rejected the proposed relationship changes.
    A graph_cycle fails the atomic mutation. Capacity and readiness
    failures allow the caller to retry. The response omits node identifiers.

        Attributes:
            code (GraphConstraintWriteErrorCode):
            retryable (bool): False for a semantic cycle violation and true for a temporary validation failure.
    """

    code: GraphConstraintWriteErrorCode
    retryable: bool
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        code = self.code.value

        retryable = self.retryable

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "code": code,
                "retryable": retryable,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        code = GraphConstraintWriteErrorCode(d.pop("code"))

        retryable = d.pop("retryable")

        graph_constraint_write_error = cls(
            code=code,
            retryable=retryable,
        )

        graph_constraint_write_error.additional_properties = d
        return graph_constraint_write_error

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
