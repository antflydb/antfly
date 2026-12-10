from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_metric_rerank import GraphMetricRerank
    from ..models.query_evaluation_stage import QueryEvaluationStage
    from ..models.reranker_config import RerankerConfig


T = TypeVar("T", bound="QueryRerankStage")


@_attrs_define
class QueryRerankStage:
    """Exactly one of `graph_metric`, `model` or `evaluate`. Stages run in list order and
    each one's `candidate_count` is its window: the first stage's window is the
    retrieval window, and each later stage reranks the top `candidate_count` of the
    previous stage's output, dropping the rest. A first stage without
    `candidate_count` covers what the stages after it need (a model before `evaluate`
    orders every evaluated candidate); a later one reranks everything its predecessor
    kept. A later stage whose
    `candidate_count` exceeds its predecessor's window is rejected, so a cascade such
    as `[{"evaluate": {"candidate_count": 100, ...}}, {"model": {"candidate_count": 20}}]`
    is always explicit.

        Attributes:
            graph_metric (GraphMetricRerank | Unset): Blends a published graph metric into hit scores. Multi-shard tables
                require a globally coordinated metric snapshot and otherwise return
                graph_metric_global_materialization_required.
            model (RerankerConfig | Unset): A unified configuration for a reranking provider. Example: {'provider':
                'cohere', 'model': 'rerank-v4.0-pro', 'field': 'content'}.
            evaluate (QueryEvaluationStage | Unset): Inference over the candidates. Computed values that need it come from
                `computed`; `post_filter` and `_computed` orders and aggregations apply here.
    """

    graph_metric: GraphMetricRerank | Unset = UNSET
    model: RerankerConfig | Unset = UNSET
    evaluate: QueryEvaluationStage | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        graph_metric: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_metric, Unset):
            graph_metric = self.graph_metric.to_dict()

        model: dict[str, Any] | Unset = UNSET
        if not isinstance(self.model, Unset):
            model = self.model.to_dict()

        evaluate: dict[str, Any] | Unset = UNSET
        if not isinstance(self.evaluate, Unset):
            evaluate = self.evaluate.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if graph_metric is not UNSET:
            field_dict["graph_metric"] = graph_metric
        if model is not UNSET:
            field_dict["model"] = model
        if evaluate is not UNSET:
            field_dict["evaluate"] = evaluate

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_metric_rerank import GraphMetricRerank
        from ..models.query_evaluation_stage import QueryEvaluationStage
        from ..models.reranker_config import RerankerConfig

        d = dict(src_dict)
        _graph_metric = d.pop("graph_metric", UNSET)
        graph_metric: GraphMetricRerank | Unset
        if isinstance(_graph_metric, Unset):
            graph_metric = UNSET
        else:
            graph_metric = GraphMetricRerank.from_dict(_graph_metric)

        _model = d.pop("model", UNSET)
        model: RerankerConfig | Unset
        if isinstance(_model, Unset):
            model = UNSET
        else:
            model = RerankerConfig.from_dict(_model)

        _evaluate = d.pop("evaluate", UNSET)
        evaluate: QueryEvaluationStage | Unset
        if isinstance(_evaluate, Unset):
            evaluate = UNSET
        else:
            evaluate = QueryEvaluationStage.from_dict(_evaluate)

        query_rerank_stage = cls(
            graph_metric=graph_metric,
            model=model,
            evaluate=evaluate,
        )

        return query_rerank_stage
