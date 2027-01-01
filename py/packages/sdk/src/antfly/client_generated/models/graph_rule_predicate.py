from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.graph_rule_predicate_origin import GraphRulePredicateOrigin
from ..models.graph_rule_predicate_recursion import GraphRulePredicateRecursion

T = TypeVar("T", bound="GraphRulePredicate")


@_attrs_define
class GraphRulePredicate:
    """
    Attributes:
        name (str):
        arity (int):
        origin (GraphRulePredicateOrigin):
        stratum (int): Evaluation layer. A predicate is evaluated after every predicate in a lower stratum; stored
            predicates are 0.
        recursion (GraphRulePredicateRecursion): `general` is mutual or nonlinear recursion, which cannot run as a
            query.
        uses_negation (bool): True when the predicate, or one it depends on, is defined with `not`. Its facts then hold
            for the stored fact set, not for the world.
    """

    name: str
    arity: int
    origin: GraphRulePredicateOrigin
    stratum: int
    recursion: GraphRulePredicateRecursion
    uses_negation: bool
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        name = self.name

        arity = self.arity

        origin = self.origin.value

        stratum = self.stratum

        recursion = self.recursion.value

        uses_negation = self.uses_negation

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "name": name,
                "arity": arity,
                "origin": origin,
                "stratum": stratum,
                "recursion": recursion,
                "uses_negation": uses_negation,
            }
        )

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        name = d.pop("name")

        arity = d.pop("arity")

        origin = GraphRulePredicateOrigin(d.pop("origin"))

        stratum = d.pop("stratum")

        recursion = GraphRulePredicateRecursion(d.pop("recursion"))

        uses_negation = d.pop("uses_negation")

        graph_rule_predicate = cls(
            name=name,
            arity=arity,
            origin=origin,
            stratum=stratum,
            recursion=recursion,
            uses_negation=uses_negation,
        )

        graph_rule_predicate.additional_properties = d
        return graph_rule_predicate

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
