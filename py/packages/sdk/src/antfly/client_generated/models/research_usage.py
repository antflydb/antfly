from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.agent_role_usage import AgentRoleUsage


T = TypeVar("T", bound="ResearchUsage")


@_attrs_define
class ResearchUsage:
    """
    Attributes:
        llm_calls (int | Unset): Model calls across every role.
        tool_calls (int | Unset): Tool calls across every researcher.
        researcher_runs (int | Unset): Researcher executions.
        rounds (int | Unset): Research rounds completed.
        evidence_count (int | Unset): Evidence items in the registry.
        elapsed_ms (int | Unset): Wall-clock time consumed so far.
        input_tokens (int | Unset): Input tokens across every model call, researchers included.
        output_tokens (int | Unset):
        total_tokens (int | Unset):
        estimated_calls (int | Unset): Model calls whose usage the provider did not report; their input tokens are
            estimates.
        cost_micro_usd (int | Unset): Model cost in micro-USD from the node's agents.model_prices table; present only
            when every call was priced.
        roles (list[AgentRoleUsage] | Unset):
    """

    llm_calls: int | Unset = UNSET
    tool_calls: int | Unset = UNSET
    researcher_runs: int | Unset = UNSET
    rounds: int | Unset = UNSET
    evidence_count: int | Unset = UNSET
    elapsed_ms: int | Unset = UNSET
    input_tokens: int | Unset = UNSET
    output_tokens: int | Unset = UNSET
    total_tokens: int | Unset = UNSET
    estimated_calls: int | Unset = UNSET
    cost_micro_usd: int | Unset = UNSET
    roles: list[AgentRoleUsage] | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        llm_calls = self.llm_calls

        tool_calls = self.tool_calls

        researcher_runs = self.researcher_runs

        rounds = self.rounds

        evidence_count = self.evidence_count

        elapsed_ms = self.elapsed_ms

        input_tokens = self.input_tokens

        output_tokens = self.output_tokens

        total_tokens = self.total_tokens

        estimated_calls = self.estimated_calls

        cost_micro_usd = self.cost_micro_usd

        roles: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.roles, Unset):
            roles = []
            for roles_item_data in self.roles:
                roles_item = roles_item_data.to_dict()
                roles.append(roles_item)

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if llm_calls is not UNSET:
            field_dict["llm_calls"] = llm_calls
        if tool_calls is not UNSET:
            field_dict["tool_calls"] = tool_calls
        if researcher_runs is not UNSET:
            field_dict["researcher_runs"] = researcher_runs
        if rounds is not UNSET:
            field_dict["rounds"] = rounds
        if evidence_count is not UNSET:
            field_dict["evidence_count"] = evidence_count
        if elapsed_ms is not UNSET:
            field_dict["elapsed_ms"] = elapsed_ms
        if input_tokens is not UNSET:
            field_dict["input_tokens"] = input_tokens
        if output_tokens is not UNSET:
            field_dict["output_tokens"] = output_tokens
        if total_tokens is not UNSET:
            field_dict["total_tokens"] = total_tokens
        if estimated_calls is not UNSET:
            field_dict["estimated_calls"] = estimated_calls
        if cost_micro_usd is not UNSET:
            field_dict["cost_micro_usd"] = cost_micro_usd
        if roles is not UNSET:
            field_dict["roles"] = roles

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.agent_role_usage import AgentRoleUsage

        d = dict(src_dict)
        llm_calls = d.pop("llm_calls", UNSET)

        tool_calls = d.pop("tool_calls", UNSET)

        researcher_runs = d.pop("researcher_runs", UNSET)

        rounds = d.pop("rounds", UNSET)

        evidence_count = d.pop("evidence_count", UNSET)

        elapsed_ms = d.pop("elapsed_ms", UNSET)

        input_tokens = d.pop("input_tokens", UNSET)

        output_tokens = d.pop("output_tokens", UNSET)

        total_tokens = d.pop("total_tokens", UNSET)

        estimated_calls = d.pop("estimated_calls", UNSET)

        cost_micro_usd = d.pop("cost_micro_usd", UNSET)

        _roles = d.pop("roles", UNSET)
        roles: list[AgentRoleUsage] | Unset = UNSET
        if _roles is not UNSET:
            roles = []
            for roles_item_data in _roles:
                roles_item = AgentRoleUsage.from_dict(roles_item_data)

                roles.append(roles_item)

        research_usage = cls(
            llm_calls=llm_calls,
            tool_calls=tool_calls,
            researcher_runs=researcher_runs,
            rounds=rounds,
            evidence_count=evidence_count,
            elapsed_ms=elapsed_ms,
            input_tokens=input_tokens,
            output_tokens=output_tokens,
            total_tokens=total_tokens,
            estimated_calls=estimated_calls,
            cost_micro_usd=cost_micro_usd,
            roles=roles,
        )

        research_usage.additional_properties = d
        return research_usage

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
