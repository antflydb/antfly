from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="AgentUsageBudget")


@_attrs_define
class AgentUsageBudget:
    """Optional token and cost caps for one agent request. Every model call
    reserves its worst case (estimated input plus its output limit, at the
    highest rate of any chain link) before it is sent and settles to the
    provider's reported usage afterwards, so spent plus reserved never
    exceeds a cap. A tool loop that reaches a cap stops like one that
    exhausts its call budget.

        Attributes:
            max_total_tokens (int | Unset): Cap on input plus output tokens across the request's model calls.
            max_cost_micro_usd (int | Unset): Cap on model cost in micro-USD from the node's agents.model_prices table.
                Rejected with 400 when a model in the chain has no configured price.
    """

    max_total_tokens: int | Unset = UNSET
    max_cost_micro_usd: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        max_total_tokens = self.max_total_tokens

        max_cost_micro_usd = self.max_cost_micro_usd

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if max_total_tokens is not UNSET:
            field_dict["max_total_tokens"] = max_total_tokens
        if max_cost_micro_usd is not UNSET:
            field_dict["max_cost_micro_usd"] = max_cost_micro_usd

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        max_total_tokens = d.pop("max_total_tokens", UNSET)

        max_cost_micro_usd = d.pop("max_cost_micro_usd", UNSET)

        agent_usage_budget = cls(
            max_total_tokens=max_total_tokens,
            max_cost_micro_usd=max_cost_micro_usd,
        )

        agent_usage_budget.additional_properties = d
        return agent_usage_budget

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
