from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

T = TypeVar("T", bound="AgentContextPolicies")


@_attrs_define
class AgentContextPolicies:
    """Request-scoped policies for the context hooks (see zig/POLICY_HOOKS.md).
    Each is checked against the hook's built-in and project rules before
    use; one that fails is rejected with 400, naming the rule and a
    counterexample input. An omitted hook uses the cluster's installed
    policy, or the default. Policies only choose among actions the
    mechanism allows: the prompt still fits target_input_tokens or the
    request fails as before.

        Attributes:
            compaction_target (str | Unset): Policy for agent.compaction_target, returning the percentage (25-100) of
                target_input_tokens to compact down to.
            unit_action (str | Unset): Policy for agent.unit_action, returning reduce or skip for one eligible exchange.
    """

    compaction_target: str | Unset = UNSET
    unit_action: str | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        compaction_target = self.compaction_target

        unit_action = self.unit_action

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if compaction_target is not UNSET:
            field_dict["compaction_target"] = compaction_target
        if unit_action is not UNSET:
            field_dict["unit_action"] = unit_action

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        compaction_target = d.pop("compaction_target", UNSET)

        unit_action = d.pop("unit_action", UNSET)

        agent_context_policies = cls(
            compaction_target=compaction_target,
            unit_action=unit_action,
        )

        agent_context_policies.additional_properties = d
        return agent_context_policies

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
