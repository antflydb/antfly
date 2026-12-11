from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.query_evaluation_stage_scope import QueryEvaluationStageScope
from ..types import UNSET, Unset

T = TypeVar("T", bound="QueryEvaluationStage")


@_attrs_define
class QueryEvaluationStage:
    """Inference over the candidates. Computed values that need it come from `computed`; `post_filter` and `_computed`
    orders and aggregations apply here.

        Attributes:
            scope (QueryEvaluationStageScope):
            candidate_count (int | Unset):
            max_rows (int | Unset):
            graph_query (str | Unset): Evaluate completed bindings of this named graph MATCH instead of hits.
    """

    scope: QueryEvaluationStageScope
    candidate_count: int | Unset = UNSET
    max_rows: int | Unset = UNSET
    graph_query: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        scope = self.scope.value

        candidate_count = self.candidate_count

        max_rows = self.max_rows

        graph_query = self.graph_query

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "scope": scope,
            }
        )
        if candidate_count is not UNSET:
            field_dict["candidate_count"] = candidate_count
        if max_rows is not UNSET:
            field_dict["max_rows"] = max_rows
        if graph_query is not UNSET:
            field_dict["graph_query"] = graph_query

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        scope = QueryEvaluationStageScope(d.pop("scope"))

        candidate_count = d.pop("candidate_count", UNSET)

        max_rows = d.pop("max_rows", UNSET)

        graph_query = d.pop("graph_query", UNSET)

        query_evaluation_stage = cls(
            scope=scope,
            candidate_count=candidate_count,
            max_rows=max_rows,
            graph_query=graph_query,
        )

        return query_evaluation_stage
