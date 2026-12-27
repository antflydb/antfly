from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_metric_profile import GraphMetricProfile
    from ..models.join_profile import JoinProfile
    from ..models.merge_profile import MergeProfile
    from ..models.query_profile_dense_indexes import QueryProfileDenseIndexes
    from ..models.query_profile_value_verification import QueryProfileValueVerification
    from ..models.reranker_profile import RerankerProfile
    from ..models.shards_profile import ShardsProfile
    from ..models.sort_profile import SortProfile


T = TypeVar("T", bound="QueryProfile")


@_attrs_define
class QueryProfile:
    """Detailed execution profiling for a query. Present in the response
    when the request sets `profile: true`.

        Attributes:
            dense_indexes (QueryProfileDenseIndexes | Unset): Per-index dense search settings and contributions to the
                returned page. A zero count can also result from fusion or paging.
            aggregation_execution (str | Unset): Aggregation execution path, such as materialized_temporal or scan. Present
                when the executor reports it.
            value_verification (QueryProfileValueVerification | Unset): Actual logical value verification work, summed
                across participating shards; plans describe selected physical fields and scan fallback reasons. Budgets remain
                per shard.
            shards (ShardsProfile | Unset): Shard-level execution statistics.
            join (JoinProfile | Unset): Join execution statistics.
            reranker (RerankerProfile | Unset): Reranking execution statistics.
            merge (MergeProfile | Unset): Result merge statistics for hybrid search.
            graph_metrics (list[GraphMetricProfile] | Unset): Graph metric freshness and generation details for metric-aware
                query work.
            sort (SortProfile | Unset): Sort execution profile. These fields are the stable public diagnostic
                surface. Low-level implementation counters such as doc-value load
                timings, stored-source loads, collector/window internals, cost-model
                inputs, native-filter modes, and index-sort availability flags are kept
                out of normal SDK-facing query responses and may appear only in
                internal debug logs or explicit debug surfaces.
    """

    dense_indexes: QueryProfileDenseIndexes | Unset = UNSET
    aggregation_execution: str | Unset = UNSET
    value_verification: QueryProfileValueVerification | Unset = UNSET
    shards: ShardsProfile | Unset = UNSET
    join: JoinProfile | Unset = UNSET
    reranker: RerankerProfile | Unset = UNSET
    merge: MergeProfile | Unset = UNSET
    graph_metrics: list[GraphMetricProfile] | Unset = UNSET
    sort: SortProfile | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        dense_indexes: dict[str, Any] | Unset = UNSET
        if not isinstance(self.dense_indexes, Unset):
            dense_indexes = self.dense_indexes.to_dict()

        aggregation_execution = self.aggregation_execution

        value_verification: dict[str, Any] | Unset = UNSET
        if not isinstance(self.value_verification, Unset):
            value_verification = self.value_verification.to_dict()

        shards: dict[str, Any] | Unset = UNSET
        if not isinstance(self.shards, Unset):
            shards = self.shards.to_dict()

        join: dict[str, Any] | Unset = UNSET
        if not isinstance(self.join, Unset):
            join = self.join.to_dict()

        reranker: dict[str, Any] | Unset = UNSET
        if not isinstance(self.reranker, Unset):
            reranker = self.reranker.to_dict()

        merge: dict[str, Any] | Unset = UNSET
        if not isinstance(self.merge, Unset):
            merge = self.merge.to_dict()

        graph_metrics: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.graph_metrics, Unset):
            graph_metrics = []
            for graph_metrics_item_data in self.graph_metrics:
                graph_metrics_item = graph_metrics_item_data.to_dict()
                graph_metrics.append(graph_metrics_item)

        sort: dict[str, Any] | Unset = UNSET
        if not isinstance(self.sort, Unset):
            sort = self.sort.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update({})
        if dense_indexes is not UNSET:
            field_dict["dense_indexes"] = dense_indexes
        if aggregation_execution is not UNSET:
            field_dict["aggregation_execution"] = aggregation_execution
        if value_verification is not UNSET:
            field_dict["value_verification"] = value_verification
        if shards is not UNSET:
            field_dict["shards"] = shards
        if join is not UNSET:
            field_dict["join"] = join
        if reranker is not UNSET:
            field_dict["reranker"] = reranker
        if merge is not UNSET:
            field_dict["merge"] = merge
        if graph_metrics is not UNSET:
            field_dict["graph_metrics"] = graph_metrics
        if sort is not UNSET:
            field_dict["sort"] = sort

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_metric_profile import GraphMetricProfile
        from ..models.join_profile import JoinProfile
        from ..models.merge_profile import MergeProfile
        from ..models.query_profile_dense_indexes import QueryProfileDenseIndexes
        from ..models.query_profile_value_verification import QueryProfileValueVerification
        from ..models.reranker_profile import RerankerProfile
        from ..models.shards_profile import ShardsProfile
        from ..models.sort_profile import SortProfile

        d = dict(src_dict)
        _dense_indexes = d.pop("dense_indexes", UNSET)
        dense_indexes: QueryProfileDenseIndexes | Unset
        if isinstance(_dense_indexes, Unset):
            dense_indexes = UNSET
        else:
            dense_indexes = QueryProfileDenseIndexes.from_dict(_dense_indexes)

        aggregation_execution = d.pop("aggregation_execution", UNSET)

        _value_verification = d.pop("value_verification", UNSET)
        value_verification: QueryProfileValueVerification | Unset
        if isinstance(_value_verification, Unset):
            value_verification = UNSET
        else:
            value_verification = QueryProfileValueVerification.from_dict(_value_verification)

        _shards = d.pop("shards", UNSET)
        shards: ShardsProfile | Unset
        if isinstance(_shards, Unset):
            shards = UNSET
        else:
            shards = ShardsProfile.from_dict(_shards)

        _join = d.pop("join", UNSET)
        join: JoinProfile | Unset
        if isinstance(_join, Unset):
            join = UNSET
        else:
            join = JoinProfile.from_dict(_join)

        _reranker = d.pop("reranker", UNSET)
        reranker: RerankerProfile | Unset
        if isinstance(_reranker, Unset):
            reranker = UNSET
        else:
            reranker = RerankerProfile.from_dict(_reranker)

        _merge = d.pop("merge", UNSET)
        merge: MergeProfile | Unset
        if isinstance(_merge, Unset):
            merge = UNSET
        else:
            merge = MergeProfile.from_dict(_merge)

        _graph_metrics = d.pop("graph_metrics", UNSET)
        graph_metrics: list[GraphMetricProfile] | Unset = UNSET
        if _graph_metrics is not UNSET:
            graph_metrics = []
            for graph_metrics_item_data in _graph_metrics:
                graph_metrics_item = GraphMetricProfile.from_dict(graph_metrics_item_data)

                graph_metrics.append(graph_metrics_item)

        _sort = d.pop("sort", UNSET)
        sort: SortProfile | Unset
        if isinstance(_sort, Unset):
            sort = UNSET
        else:
            sort = SortProfile.from_dict(_sort)

        query_profile = cls(
            dense_indexes=dense_indexes,
            aggregation_execution=aggregation_execution,
            value_verification=value_verification,
            shards=shards,
            join=join,
            reranker=reranker,
            merge=merge,
            graph_metrics=graph_metrics,
            sort=sort,
        )

        query_profile.additional_properties = d
        return query_profile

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
