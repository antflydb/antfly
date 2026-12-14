from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.memory_assertion import MemoryAssertion
    from ..models.memory_assertion_request_append_support_type_0 import MemoryAssertionRequestAppendSupportType0


T = TypeVar("T", bound="MemoryAssertionRequest")


@_attrs_define
class MemoryAssertionRequest:
    """
    Attributes:
        assertions (list[MemoryAssertion] | Unset):
        append_support (MemoryAssertionRequestAppendSupportType0 | None | Unset):
    """

    assertions: list[MemoryAssertion] | Unset = UNSET
    append_support: MemoryAssertionRequestAppendSupportType0 | None | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        from ..models.memory_assertion_request_append_support_type_0 import MemoryAssertionRequestAppendSupportType0

        assertions: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.assertions, Unset):
            assertions = []
            for assertions_item_data in self.assertions:
                assertions_item = assertions_item_data.to_dict()
                assertions.append(assertions_item)

        append_support: dict[str, Any] | None | Unset
        if isinstance(self.append_support, Unset):
            append_support = UNSET
        elif isinstance(self.append_support, MemoryAssertionRequestAppendSupportType0):
            append_support = self.append_support.to_dict()
        else:
            append_support = self.append_support

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if assertions is not UNSET:
            field_dict["assertions"] = assertions
        if append_support is not UNSET:
            field_dict["append_support"] = append_support

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_assertion import MemoryAssertion
        from ..models.memory_assertion_request_append_support_type_0 import MemoryAssertionRequestAppendSupportType0

        d = dict(src_dict)
        _assertions = d.pop("assertions", UNSET)
        assertions: list[MemoryAssertion] | Unset = UNSET
        if _assertions is not UNSET:
            assertions = []
            for assertions_item_data in _assertions:
                assertions_item = MemoryAssertion.from_dict(assertions_item_data)

                assertions.append(assertions_item)

        def _parse_append_support(data: object) -> MemoryAssertionRequestAppendSupportType0 | None | Unset:
            if data is None:
                return data
            if isinstance(data, Unset):
                return data
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                append_support_type_0 = MemoryAssertionRequestAppendSupportType0.from_dict(data)

                return append_support_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            return cast(MemoryAssertionRequestAppendSupportType0 | None | Unset, data)

        append_support = _parse_append_support(d.pop("append_support", UNSET))

        memory_assertion_request = cls(
            assertions=assertions,
            append_support=append_support,
        )

        return memory_assertion_request
