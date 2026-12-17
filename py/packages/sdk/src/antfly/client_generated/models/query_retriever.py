from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_metric_query import GraphMetricQuery
    from ..models.query_retriever_filter import QueryRetrieverFilter
    from ..models.query_retriever_traverse import QueryRetrieverTraverse
    from ..models.semantic_retriever import SemanticRetriever
    from ..models.text_retriever import TextRetriever


T = TypeVar("T", bound="QueryRetriever")


@_attrs_define
class QueryRetriever:
    """Exactly one of `text`, `semantic`, `graph_metric` or `traverse`, with an optional `filter` on text and semantic
    retrievers.

        Attributes:
            text (TextRetriever | Unset):
            semantic (SemanticRetriever | Unset): Exactly one of `text` or `vector`. Semantic retrievers share one query
                text, template and effort. Each dense retriever has its own optional, exclusive distance bounds. Omitted bounds
                are open. Apply bounds before grouping, ranking and fusion.
            graph_metric (GraphMetricQuery | Unset): Reads a published graph metric. Score-bearing graph metric queries on
                multi-shard tables require a globally coordinated metric snapshot and otherwise return
                graph_metric_global_materialization_required instead of merging mathematically incompatible shard-local scores.
            traverse (QueryRetrieverTraverse | Unset): Ranked traversal: GraphTraversal fields plus `index`. `start` must be
                `{"result_ref": "$retrievers.<name>", "limit": n}` naming another retriever,
                including another traversal (cycles are rejected). `score` orders the list,
                which then fuses with the others: `path_cost` (the default, 1 / (1 + path
                distance), the hop count for unweighted traversals), `inverse_depth`
                (1 / (1 + hops)), or `{"expression": ...}`, a pure computed value over
                `_traverse.depth`, `_traverse.path_cost`, `_traverse.edge_weight` (the edge
                that reached the node) and `_traverse.seed_score` (the score of the start node
                it came from), for example
                `{"expression": {"divide": [{"field": "_traverse.seed_score"}, {"add": [{"literal": 1}, {"field":
                "_traverse.depth"}]}]}}`.
                `edge_weight` and `seed_score` need `include_paths: true` and are null without it;
                an expression that yields null scores 0. Nodes keep
                the request's `query` membership filter; nodes in other tables are dropped.
                On a multi-shard table the coordinator runs it across every shard from the
                global list and fuses once.
            filter_ (QueryRetrieverFilter | Unset): Structured predicate that restricts this retriever's list only, on top
                of `query`. Text and semantic retrievers accept it; graph metric and traverse retrievers reject it. Clauses that
                need a text index (`match`, `query_string`) are rejected.
    """

    text: TextRetriever | Unset = UNSET
    semantic: SemanticRetriever | Unset = UNSET
    graph_metric: GraphMetricQuery | Unset = UNSET
    traverse: QueryRetrieverTraverse | Unset = UNSET
    filter_: QueryRetrieverFilter | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        text: dict[str, Any] | Unset = UNSET
        if not isinstance(self.text, Unset):
            text = self.text.to_dict()

        semantic: dict[str, Any] | Unset = UNSET
        if not isinstance(self.semantic, Unset):
            semantic = self.semantic.to_dict()

        graph_metric: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_metric, Unset):
            graph_metric = self.graph_metric.to_dict()

        traverse: dict[str, Any] | Unset = UNSET
        if not isinstance(self.traverse, Unset):
            traverse = self.traverse.to_dict()

        filter_: dict[str, Any] | Unset = UNSET
        if not isinstance(self.filter_, Unset):
            filter_ = self.filter_.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if text is not UNSET:
            field_dict["text"] = text
        if semantic is not UNSET:
            field_dict["semantic"] = semantic
        if graph_metric is not UNSET:
            field_dict["graph_metric"] = graph_metric
        if traverse is not UNSET:
            field_dict["traverse"] = traverse
        if filter_ is not UNSET:
            field_dict["filter"] = filter_

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_metric_query import GraphMetricQuery
        from ..models.query_retriever_filter import QueryRetrieverFilter
        from ..models.query_retriever_traverse import QueryRetrieverTraverse
        from ..models.semantic_retriever import SemanticRetriever
        from ..models.text_retriever import TextRetriever

        d = dict(src_dict)
        _text = d.pop("text", UNSET)
        text: TextRetriever | Unset
        if isinstance(_text, Unset):
            text = UNSET
        else:
            text = TextRetriever.from_dict(_text)

        _semantic = d.pop("semantic", UNSET)
        semantic: SemanticRetriever | Unset
        if isinstance(_semantic, Unset):
            semantic = UNSET
        else:
            semantic = SemanticRetriever.from_dict(_semantic)

        _graph_metric = d.pop("graph_metric", UNSET)
        graph_metric: GraphMetricQuery | Unset
        if isinstance(_graph_metric, Unset):
            graph_metric = UNSET
        else:
            graph_metric = GraphMetricQuery.from_dict(_graph_metric)

        _traverse = d.pop("traverse", UNSET)
        traverse: QueryRetrieverTraverse | Unset
        if isinstance(_traverse, Unset):
            traverse = UNSET
        else:
            traverse = QueryRetrieverTraverse.from_dict(_traverse)

        _filter_ = d.pop("filter", UNSET)
        filter_: QueryRetrieverFilter | Unset
        if isinstance(_filter_, Unset):
            filter_ = UNSET
        else:
            filter_ = QueryRetrieverFilter.from_dict(_filter_)

        query_retriever = cls(
            text=text,
            semantic=semantic,
            graph_metric=graph_metric,
            traverse=traverse,
            filter_=filter_,
        )

        return query_retriever
