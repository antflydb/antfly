from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

T = TypeVar("T", bound="MemoryRelationshipProposalRequestAssertionDerivationType0")


@_attrs_define
class MemoryRelationshipProposalRequestAssertionDerivationType0:
    """
    Attributes:
        rule (str):
        config_generation (int):
    """

    rule: str
    config_generation: int

    def to_dict(self) -> dict[str, Any]:
        rule = self.rule

        config_generation = self.config_generation

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "rule": rule,
                "config_generation": config_generation,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        rule = d.pop("rule")

        config_generation = d.pop("config_generation")

        memory_relationship_proposal_request_assertion_derivation_type_0 = cls(
            rule=rule,
            config_generation=config_generation,
        )

        return memory_relationship_proposal_request_assertion_derivation_type_0
