from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.graph_rule_preview_evaluation import GraphRulePreviewEvaluation
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_query_result import GraphQueryResult
    from ..models.graph_rule_predicate import GraphRulePredicate


T = TypeVar("T", bound="GraphRulePreview")


@_attrs_define
class GraphRulePreview:
    """
    Attributes:
        predicate (str):
        evaluation (GraphRulePreviewEvaluation):
        predicates (list[GraphRulePredicate]): Every predicate the program reads or defines, stored ones first, then
            derived ones in evaluation order.
        reason (str | Unset): Why the predicate cannot run as a query. Present when `evaluation` is `fixpoint_required`.
        cypher (str | Unset): The statement the predicate was rewritten to. Present when `evaluation` is `query_time`.
        branches (int | Unset): Number of alternative derivations joined in `cypher`.
        result (GraphQueryResult | Unset):
    """

    predicate: str
    evaluation: GraphRulePreviewEvaluation
    predicates: list[GraphRulePredicate]
    reason: str | Unset = UNSET
    cypher: str | Unset = UNSET
    branches: int | Unset = UNSET
    result: GraphQueryResult | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        predicate = self.predicate

        evaluation = self.evaluation.value

        predicates = []
        for predicates_item_data in self.predicates:
            predicates_item = predicates_item_data.to_dict()
            predicates.append(predicates_item)

        reason = self.reason

        cypher = self.cypher

        branches = self.branches

        result: dict[str, Any] | Unset = UNSET
        if not isinstance(self.result, Unset):
            result = self.result.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "predicate": predicate,
                "evaluation": evaluation,
                "predicates": predicates,
            }
        )
        if reason is not UNSET:
            field_dict["reason"] = reason
        if cypher is not UNSET:
            field_dict["cypher"] = cypher
        if branches is not UNSET:
            field_dict["branches"] = branches
        if result is not UNSET:
            field_dict["result"] = result

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_query_result import GraphQueryResult
        from ..models.graph_rule_predicate import GraphRulePredicate

        d = dict(src_dict)
        predicate = d.pop("predicate")

        evaluation = GraphRulePreviewEvaluation(d.pop("evaluation"))

        predicates = []
        _predicates = d.pop("predicates")
        for predicates_item_data in _predicates:
            predicates_item = GraphRulePredicate.from_dict(predicates_item_data)

            predicates.append(predicates_item)

        reason = d.pop("reason", UNSET)

        cypher = d.pop("cypher", UNSET)

        branches = d.pop("branches", UNSET)

        _result = d.pop("result", UNSET)
        result: GraphQueryResult | Unset
        if isinstance(_result, Unset):
            result = UNSET
        else:
            result = GraphQueryResult.from_dict(_result)

        graph_rule_preview = cls(
            predicate=predicate,
            evaluation=evaluation,
            predicates=predicates,
            reason=reason,
            cypher=cypher,
            branches=branches,
            result=result,
        )

        graph_rule_preview.additional_properties = d
        return graph_rule_preview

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
