from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.query_evaluation_aggregation_scope import QueryEvaluationAggregationScope
from ..models.query_evaluation_scope import QueryEvaluationScope
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.query_evaluation_aggregations import QueryEvaluationAggregations
    from ..models.query_evaluation_compute import QueryEvaluationCompute
    from ..models.query_evaluation_order_by_item import QueryEvaluationOrderByItem
    from ..models.query_evaluation_projection import QueryEvaluationProjection
    from ..models.query_evaluation_where import QueryEvaluationWhere


T = TypeVar("T", bound="QueryEvaluation")


@_attrs_define
class QueryEvaluation:
    """Evaluate expressions after global retrieval merging, before final
    offset/limit. Candidates require candidate_count; matches require
    max_rows and fail if the full qualifying population exceeds that budget.
    Cursor pagination, pruning, and ordinary aggregations cannot be combined
    with evaluation. A reranker may order the candidates first (candidates
    scope only). NULL inputs skip inference; errors fail.
    Evaluation working memory is bounded at 64 MiB per request; exceeding it
    fails with a decision limit error instead of returning partial results.
    Embedded storage queries reject evaluation.

        Attributes:
            scope (QueryEvaluationScope):
            graph_query (str | Unset): Evaluate completed bindings of this named graph MATCH instead of retrieval hits.
                Fields use alias.document.path or alias.key. Existing graph aggregates cannot be combined with this stage.
            aggregation_scope (QueryEvaluationAggregationScope | Unset): Rows evaluation aggregations count. `accepted`
                (default) counts rows `where` accepts; `evaluated` counts every evaluated row, so `where` narrows hits but not
                facets.
            candidate_count (int | Unset):
            max_rows (int | Unset):
            compute (QueryEvaluationCompute | Unset):
            projection (QueryEvaluationProjection | Unset): Pure named values in the `select` grammar, computed on the SQL
                scalar engine before `compute`. `compute`, `where`, `order_by` and `aggregations` may reference them. Requires
                `compute` or `projection`; not valid with `graph_query`.
            where (QueryEvaluationWhere | Unset): Exactly one of eq, neq, lt, lte, gt, gte (two expressions), is_null
                (expression), not (predicate), and, or (predicate arrays). Comparisons propagate NULL.
            order_by (list[QueryEvaluationOrderByItem] | Unset):
            aggregations (QueryEvaluationAggregations | Unset):
    """

    scope: QueryEvaluationScope
    graph_query: str | Unset = UNSET
    aggregation_scope: QueryEvaluationAggregationScope | Unset = UNSET
    candidate_count: int | Unset = UNSET
    max_rows: int | Unset = UNSET
    compute: QueryEvaluationCompute | Unset = UNSET
    projection: QueryEvaluationProjection | Unset = UNSET
    where: QueryEvaluationWhere | Unset = UNSET
    order_by: list[QueryEvaluationOrderByItem] | Unset = UNSET
    aggregations: QueryEvaluationAggregations | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        scope = self.scope.value

        graph_query = self.graph_query

        aggregation_scope: str | Unset = UNSET
        if not isinstance(self.aggregation_scope, Unset):
            aggregation_scope = self.aggregation_scope.value

        candidate_count = self.candidate_count

        max_rows = self.max_rows

        compute: dict[str, Any] | Unset = UNSET
        if not isinstance(self.compute, Unset):
            compute = self.compute.to_dict()

        projection: dict[str, Any] | Unset = UNSET
        if not isinstance(self.projection, Unset):
            projection = self.projection.to_dict()

        where: dict[str, Any] | Unset = UNSET
        if not isinstance(self.where, Unset):
            where = self.where.to_dict()

        order_by: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.order_by, Unset):
            order_by = []
            for order_by_item_data in self.order_by:
                order_by_item = order_by_item_data.to_dict()
                order_by.append(order_by_item)

        aggregations: dict[str, Any] | Unset = UNSET
        if not isinstance(self.aggregations, Unset):
            aggregations = self.aggregations.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "scope": scope,
            }
        )
        if graph_query is not UNSET:
            field_dict["graph_query"] = graph_query
        if aggregation_scope is not UNSET:
            field_dict["aggregation_scope"] = aggregation_scope
        if candidate_count is not UNSET:
            field_dict["candidate_count"] = candidate_count
        if max_rows is not UNSET:
            field_dict["max_rows"] = max_rows
        if compute is not UNSET:
            field_dict["compute"] = compute
        if projection is not UNSET:
            field_dict["projection"] = projection
        if where is not UNSET:
            field_dict["where"] = where
        if order_by is not UNSET:
            field_dict["order_by"] = order_by
        if aggregations is not UNSET:
            field_dict["aggregations"] = aggregations

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_evaluation_aggregations import QueryEvaluationAggregations
        from ..models.query_evaluation_compute import QueryEvaluationCompute
        from ..models.query_evaluation_order_by_item import QueryEvaluationOrderByItem
        from ..models.query_evaluation_projection import QueryEvaluationProjection
        from ..models.query_evaluation_where import QueryEvaluationWhere

        d = dict(src_dict)
        scope = QueryEvaluationScope(d.pop("scope"))

        graph_query = d.pop("graph_query", UNSET)

        _aggregation_scope = d.pop("aggregation_scope", UNSET)
        aggregation_scope: QueryEvaluationAggregationScope | Unset
        if isinstance(_aggregation_scope, Unset):
            aggregation_scope = UNSET
        else:
            aggregation_scope = QueryEvaluationAggregationScope(_aggregation_scope)

        candidate_count = d.pop("candidate_count", UNSET)

        max_rows = d.pop("max_rows", UNSET)

        _compute = d.pop("compute", UNSET)
        compute: QueryEvaluationCompute | Unset
        if isinstance(_compute, Unset):
            compute = UNSET
        else:
            compute = QueryEvaluationCompute.from_dict(_compute)

        _projection = d.pop("projection", UNSET)
        projection: QueryEvaluationProjection | Unset
        if isinstance(_projection, Unset):
            projection = UNSET
        else:
            projection = QueryEvaluationProjection.from_dict(_projection)

        _where = d.pop("where", UNSET)
        where: QueryEvaluationWhere | Unset
        if isinstance(_where, Unset):
            where = UNSET
        else:
            where = QueryEvaluationWhere.from_dict(_where)

        _order_by = d.pop("order_by", UNSET)
        order_by: list[QueryEvaluationOrderByItem] | Unset = UNSET
        if _order_by is not UNSET:
            order_by = []
            for order_by_item_data in _order_by:
                order_by_item = QueryEvaluationOrderByItem.from_dict(order_by_item_data)

                order_by.append(order_by_item)

        _aggregations = d.pop("aggregations", UNSET)
        aggregations: QueryEvaluationAggregations | Unset
        if isinstance(_aggregations, Unset):
            aggregations = UNSET
        else:
            aggregations = QueryEvaluationAggregations.from_dict(_aggregations)

        query_evaluation = cls(
            scope=scope,
            graph_query=graph_query,
            aggregation_scope=aggregation_scope,
            candidate_count=candidate_count,
            max_rows=max_rows,
            compute=compute,
            projection=projection,
            where=where,
            order_by=order_by,
            aggregations=aggregations,
        )

        return query_evaluation
