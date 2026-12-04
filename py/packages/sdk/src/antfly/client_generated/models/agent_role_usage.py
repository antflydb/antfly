from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.agent_role_usage_role import AgentRoleUsageRole
from ..types import UNSET, Unset

T = TypeVar("T", bound="AgentRoleUsage")


@_attrs_define
class AgentRoleUsage:
    """Model usage for one role of an agent run.

    Attributes:
        role (AgentRoleUsageRole):
        llm_calls (int | Unset):
        estimated_calls (int | Unset): Calls whose usage the provider did not report; their input tokens are estimates.
        input_tokens (int | Unset):
        output_tokens (int | Unset):
        cost_micro_usd (int | Unset): Present only when every call of the role was priced.
    """

    role: AgentRoleUsageRole
    llm_calls: int | Unset = UNSET
    estimated_calls: int | Unset = UNSET
    input_tokens: int | Unset = UNSET
    output_tokens: int | Unset = UNSET
    cost_micro_usd: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        role = self.role.value

        llm_calls = self.llm_calls

        estimated_calls = self.estimated_calls

        input_tokens = self.input_tokens

        output_tokens = self.output_tokens

        cost_micro_usd = self.cost_micro_usd

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "role": role,
            }
        )
        if llm_calls is not UNSET:
            field_dict["llm_calls"] = llm_calls
        if estimated_calls is not UNSET:
            field_dict["estimated_calls"] = estimated_calls
        if input_tokens is not UNSET:
            field_dict["input_tokens"] = input_tokens
        if output_tokens is not UNSET:
            field_dict["output_tokens"] = output_tokens
        if cost_micro_usd is not UNSET:
            field_dict["cost_micro_usd"] = cost_micro_usd

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        role = AgentRoleUsageRole(d.pop("role"))

        llm_calls = d.pop("llm_calls", UNSET)

        estimated_calls = d.pop("estimated_calls", UNSET)

        input_tokens = d.pop("input_tokens", UNSET)

        output_tokens = d.pop("output_tokens", UNSET)

        cost_micro_usd = d.pop("cost_micro_usd", UNSET)

        agent_role_usage = cls(
            role=role,
            llm_calls=llm_calls,
            estimated_calls=estimated_calls,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            cost_micro_usd=cost_micro_usd,
        )

        agent_role_usage.additional_properties = d
        return agent_role_usage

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
