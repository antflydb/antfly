from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_query_limits import GraphQueryLimits


T = TypeVar("T", bound="GraphRulePreviewRequest")


@_attrs_define
class GraphRulePreviewRequest:
    """
    Attributes:
        rules (str): Rule program text: property directives such as `:- transitive(reports_to).` and rules such as
            `owner(S, P) :- part_of(S, T), leads(P, T), not departed(P).`
        predicate (str): The predicate to preview. It must be stored in the graph or defined by `rules`.
        key_property (str | Unset): Node property that identifies a node. Constants and comparisons in rules use it, and
            it is the value returned for each argument. Default: 'id'.
        limits (GraphQueryLimits | Unset):
    """

    rules: str
    predicate: str
    key_property: str | Unset = "id"
    limits: GraphQueryLimits | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        rules = self.rules

        predicate = self.predicate

        key_property = self.key_property

        limits: dict[str, Any] | Unset = UNSET
        if not isinstance(self.limits, Unset):
            limits = self.limits.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "rules": rules,
                "predicate": predicate,
            }
        )
        if key_property is not UNSET:
            field_dict["key_property"] = key_property
        if limits is not UNSET:
            field_dict["limits"] = limits

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_query_limits import GraphQueryLimits

        d = dict(src_dict)
        rules = d.pop("rules")

        predicate = d.pop("predicate")

        key_property = d.pop("key_property", UNSET)

        _limits = d.pop("limits", UNSET)
        limits: GraphQueryLimits | Unset
        if isinstance(_limits, Unset):
            limits = UNSET
        else:
            limits = GraphQueryLimits.from_dict(_limits)

        graph_rule_preview_request = cls(
            rules=rules,
            predicate=predicate,
            key_property=key_property,
            limits=limits,
        )

        return graph_rule_preview_request
