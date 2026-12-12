from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

if TYPE_CHECKING:
    from ..models.memory_assertion_request_append_support_type_0_evidence_item import (
        MemoryAssertionRequestAppendSupportType0EvidenceItem,
    )


T = TypeVar("T", bound="MemoryAssertionRequestAppendSupportType0")


@_attrs_define
class MemoryAssertionRequestAppendSupportType0:
    """
    Attributes:
        id (str):
        expected_revision (int):
        evidence (list[MemoryAssertionRequestAppendSupportType0EvidenceItem]):
    """

    id: str
    expected_revision: int
    evidence: list[MemoryAssertionRequestAppendSupportType0EvidenceItem]

    def to_dict(self) -> dict[str, Any]:
        id = self.id

        expected_revision = self.expected_revision

        evidence = []
        for evidence_item_data in self.evidence:
            evidence_item = evidence_item_data.to_dict()
            evidence.append(evidence_item)

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "id": id,
                "expected_revision": expected_revision,
                "evidence": evidence,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_assertion_request_append_support_type_0_evidence_item import (
            MemoryAssertionRequestAppendSupportType0EvidenceItem,
        )

        d = dict(src_dict)
        id = d.pop("id")

        expected_revision = d.pop("expected_revision")

        evidence = []
        _evidence = d.pop("evidence")
        for evidence_item_data in _evidence:
            evidence_item = MemoryAssertionRequestAppendSupportType0EvidenceItem.from_dict(evidence_item_data)

            evidence.append(evidence_item)

        memory_assertion_request_append_support_type_0 = cls(
            id=id,
            expected_revision=expected_revision,
            evidence=evidence,
        )

        return memory_assertion_request_append_support_type_0
