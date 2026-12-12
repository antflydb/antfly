from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.query_evaluation_aggregations_additional_property_scope import (
    QueryEvaluationAggregationsAdditionalPropertyScope,
)
from ..models.query_evaluation_aggregations_additional_property_type import (
    QueryEvaluationAggregationsAdditionalPropertyType,
)
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.query_expression import QueryExpression


T = TypeVar("T", bound="QueryEvaluationAggregationsAdditionalProperty")


@_attrs_define
class QueryEvaluationAggregationsAdditionalProperty:
    """
    Attributes:
        type_ (QueryEvaluationAggregationsAdditionalPropertyType):
        expression (QueryExpression): Exactly one of literal, field, ref, or call. A call requires input and
            decider. ai_decide requires questions; ai_probability requires statement;
            ai_choice and ai_score require instructions and criteria. Named refs may
            select nested JSON members with dotted paths. Binding cycles are invalid.
        scope (QueryEvaluationAggregationsAdditionalPropertyScope | Unset): Rows aggregated; `candidates` (default)
            every evaluated row, `hits` the returned page.
    """

    type_: QueryEvaluationAggregationsAdditionalPropertyType
    expression: QueryExpression
    scope: QueryEvaluationAggregationsAdditionalPropertyScope | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        type_ = self.type_.value

        expression = self.expression.to_dict()

        scope: str | Unset = UNSET
        if not isinstance(self.scope, Unset):
            scope = self.scope.value

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "type": type_,
                "expression": expression,
            }
        )
        if scope is not UNSET:
            field_dict["scope"] = scope

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_expression import QueryExpression

        d = dict(src_dict)
        type_ = QueryEvaluationAggregationsAdditionalPropertyType(d.pop("type"))

        expression = QueryExpression.from_dict(d.pop("expression"))

        _scope = d.pop("scope", UNSET)
        scope: QueryEvaluationAggregationsAdditionalPropertyScope | Unset
        if isinstance(_scope, Unset):
            scope = UNSET
        else:
            scope = QueryEvaluationAggregationsAdditionalPropertyScope(_scope)

        query_evaluation_aggregations_additional_property = cls(
            type_=type_,
            expression=expression,
            scope=scope,
        )

        return query_evaluation_aggregations_additional_property
