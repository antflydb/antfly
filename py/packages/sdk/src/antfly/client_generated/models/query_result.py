from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.query_result_base_source_ranking import QueryResultBaseSourceRanking
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.graph_query_results import GraphQueryResults
    from ..models.query_hits import QueryHits
    from ..models.query_profile import QueryProfile
    from ..models.query_result_base_aggregations import QueryResultBaseAggregations
    from ..models.query_result_base_evaluation import QueryResultBaseEvaluation
    from ..models.query_result_base_graph_metric_results import QueryResultBaseGraphMetricResults
    from ..models.search_read_freshness import SearchReadFreshness
    from ..models.search_read_observation import SearchReadObservation
    from ..models.search_shard_read import SearchShardRead


T = TypeVar("T", bound="QueryResult")


@_attrs_define
class QueryResult:
    """Result of a canonical query operation.

    Attributes:
        took (int): Duration of the query in milliseconds.
        status (int): HTTP status code of the query operation.
        resolved_indexes (list[str] | Unset): Concrete index names selected for this query before embedding and
            execution.
        source_ranking (QueryResultBaseSourceRanking | Unset): Ranking contract for a composed result.
        next_source_cursor (str | Unset): Opaque continuation for composed queries. Pass as source_cursor with the same
            query; valid until the earliest retained leaf cut expires (default five minutes; maximum one hour). Publication
            and restart preserve it; authorization and incarnation fences remain enforced.
        remote_snapshot (str | Unset): Opaque snapshot to echo with ordered pagination. Native tokens retain the
            complete physical generation; lake tokens retain the archive publication, metadata and accepted WAL cut, for the
            configured retention period (default five minutes; maximum one hour). Every use rechecks access, incarnation and
            recipe. Unavailable retained generations return 409.
        consistency (SearchReadObservation | Unset):
        freshness (SearchReadFreshness | Unset):
        revision_token (str | Unset): Opaque lower bound for subsequent reads on this table. Does not pin storage. A
            change in revision domain can invalidate the token.
        shard_reads (list[SearchShardRead] | Unset): Published observations for a coordinated read across independent
            shard revision spaces. Replaces top-level consistency and freshness. Revisions are comparable only within the
            same shard. A scalar minimum_revision cannot describe this frontier.
        live_read (bool | Unset): True when an ordered query read live state because this deployment's storage (Lite)
            cannot retain a snapshot. No remote_snapshot is returned, so the page cannot be continued with search_after or
            search_before.
        evaluation (QueryResultBaseEvaluation | Unset): Function evaluation scope, population, usage, and scoped
            aggregations.
        hits (QueryHits | Unset): A list of query hits.
        aggregations (QueryResultBaseAggregations | Unset): Aggregation results keyed by the user-defined aggregation
            names from the request.
            Contains computed metrics or buckets depending on the aggregation type.
        graph_metric_results (QueryResultBaseGraphMetricResults | Unset): Results from direct graph metric reads.
        profile (QueryProfile | Unset): Detailed execution profiling for a query. Present in the response
            when the request sets `profile: true`.
        error (str | Unset): Error message if the query failed.
        table (str | Unset): Which table this result came from
        graph_results (GraphQueryResults | Unset): Non-empty canonical graph results keyed exactly by graph_queries
            operation name. Keys use the versioned GraphIdentifier policy.
    """

    took: int
    status: int
    resolved_indexes: list[str] | Unset = UNSET
    source_ranking: QueryResultBaseSourceRanking | Unset = UNSET
    next_source_cursor: str | Unset = UNSET
    remote_snapshot: str | Unset = UNSET
    consistency: SearchReadObservation | Unset = UNSET
    freshness: SearchReadFreshness | Unset = UNSET
    revision_token: str | Unset = UNSET
    shard_reads: list[SearchShardRead] | Unset = UNSET
    live_read: bool | Unset = UNSET
    evaluation: QueryResultBaseEvaluation | Unset = UNSET
    hits: QueryHits | Unset = UNSET
    aggregations: QueryResultBaseAggregations | Unset = UNSET
    graph_metric_results: QueryResultBaseGraphMetricResults | Unset = UNSET
    profile: QueryProfile | Unset = UNSET
    error: str | Unset = UNSET
    table: str | Unset = UNSET
    graph_results: GraphQueryResults | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        took = self.took

        status = self.status

        resolved_indexes: list[str] | Unset = UNSET
        if not isinstance(self.resolved_indexes, Unset):
            resolved_indexes = self.resolved_indexes

        source_ranking: str | Unset = UNSET
        if not isinstance(self.source_ranking, Unset):
            source_ranking = self.source_ranking.value

        next_source_cursor = self.next_source_cursor

        remote_snapshot = self.remote_snapshot

        consistency: dict[str, Any] | Unset = UNSET
        if not isinstance(self.consistency, Unset):
            consistency = self.consistency.to_dict()

        freshness: dict[str, Any] | Unset = UNSET
        if not isinstance(self.freshness, Unset):
            freshness = self.freshness.to_dict()

        revision_token = self.revision_token

        shard_reads: list[dict[str, Any]] | Unset = UNSET
        if not isinstance(self.shard_reads, Unset):
            shard_reads = []
            for shard_reads_item_data in self.shard_reads:
                shard_reads_item = shard_reads_item_data.to_dict()
                shard_reads.append(shard_reads_item)

        live_read = self.live_read

        evaluation: dict[str, Any] | Unset = UNSET
        if not isinstance(self.evaluation, Unset):
            evaluation = self.evaluation.to_dict()

        hits: dict[str, Any] | Unset = UNSET
        if not isinstance(self.hits, Unset):
            hits = self.hits.to_dict()

        aggregations: dict[str, Any] | Unset = UNSET
        if not isinstance(self.aggregations, Unset):
            aggregations = self.aggregations.to_dict()

        graph_metric_results: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_metric_results, Unset):
            graph_metric_results = self.graph_metric_results.to_dict()

        profile: dict[str, Any] | Unset = UNSET
        if not isinstance(self.profile, Unset):
            profile = self.profile.to_dict()

        error = self.error

        table = self.table

        graph_results: dict[str, Any] | Unset = UNSET
        if not isinstance(self.graph_results, Unset):
            graph_results = self.graph_results.to_dict()

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "took": took,
                "status": status,
            }
        )
        if resolved_indexes is not UNSET:
            field_dict["resolved_indexes"] = resolved_indexes
        if source_ranking is not UNSET:
            field_dict["source_ranking"] = source_ranking
        if next_source_cursor is not UNSET:
            field_dict["next_source_cursor"] = next_source_cursor
        if remote_snapshot is not UNSET:
            field_dict["remote_snapshot"] = remote_snapshot
        if consistency is not UNSET:
            field_dict["consistency"] = consistency
        if freshness is not UNSET:
            field_dict["freshness"] = freshness
        if revision_token is not UNSET:
            field_dict["revision_token"] = revision_token
        if shard_reads is not UNSET:
            field_dict["shard_reads"] = shard_reads
        if live_read is not UNSET:
            field_dict["live_read"] = live_read
        if evaluation is not UNSET:
            field_dict["evaluation"] = evaluation
        if hits is not UNSET:
            field_dict["hits"] = hits
        if aggregations is not UNSET:
            field_dict["aggregations"] = aggregations
        if graph_metric_results is not UNSET:
            field_dict["graph_metric_results"] = graph_metric_results
        if profile is not UNSET:
            field_dict["profile"] = profile
        if error is not UNSET:
            field_dict["error"] = error
        if table is not UNSET:
            field_dict["table"] = table
        if graph_results is not UNSET:
            field_dict["graph_results"] = graph_results

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.graph_query_results import GraphQueryResults
        from ..models.query_hits import QueryHits
        from ..models.query_profile import QueryProfile
        from ..models.query_result_base_aggregations import QueryResultBaseAggregations
        from ..models.query_result_base_evaluation import QueryResultBaseEvaluation
        from ..models.query_result_base_graph_metric_results import QueryResultBaseGraphMetricResults
        from ..models.search_read_freshness import SearchReadFreshness
        from ..models.search_read_observation import SearchReadObservation
        from ..models.search_shard_read import SearchShardRead

        d = dict(src_dict)
        took = d.pop("took")

        status = d.pop("status")

        resolved_indexes = cast(list[str], d.pop("resolved_indexes", UNSET))

        _source_ranking = d.pop("source_ranking", UNSET)
        source_ranking: QueryResultBaseSourceRanking | Unset
        if isinstance(_source_ranking, Unset):
            source_ranking = UNSET
        else:
            source_ranking = QueryResultBaseSourceRanking(_source_ranking)

        next_source_cursor = d.pop("next_source_cursor", UNSET)

        remote_snapshot = d.pop("remote_snapshot", UNSET)

        _consistency = d.pop("consistency", UNSET)
        consistency: SearchReadObservation | Unset
        if isinstance(_consistency, Unset):
            consistency = UNSET
        else:
            consistency = SearchReadObservation.from_dict(_consistency)

        _freshness = d.pop("freshness", UNSET)
        freshness: SearchReadFreshness | Unset
        if isinstance(_freshness, Unset):
            freshness = UNSET
        else:
            freshness = SearchReadFreshness.from_dict(_freshness)

        revision_token = d.pop("revision_token", UNSET)

        _shard_reads = d.pop("shard_reads", UNSET)
        shard_reads: list[SearchShardRead] | Unset = UNSET
        if _shard_reads is not UNSET:
            shard_reads = []
            for shard_reads_item_data in _shard_reads:
                shard_reads_item = SearchShardRead.from_dict(shard_reads_item_data)

                shard_reads.append(shard_reads_item)

        live_read = d.pop("live_read", UNSET)

        _evaluation = d.pop("evaluation", UNSET)
        evaluation: QueryResultBaseEvaluation | Unset
        if isinstance(_evaluation, Unset):
            evaluation = UNSET
        else:
            evaluation = QueryResultBaseEvaluation.from_dict(_evaluation)

        _hits = d.pop("hits", UNSET)
        hits: QueryHits | Unset
        if isinstance(_hits, Unset):
            hits = UNSET
        else:
            hits = QueryHits.from_dict(_hits)

        _aggregations = d.pop("aggregations", UNSET)
        aggregations: QueryResultBaseAggregations | Unset
        if isinstance(_aggregations, Unset):
            aggregations = UNSET
        else:
            aggregations = QueryResultBaseAggregations.from_dict(_aggregations)

        _graph_metric_results = d.pop("graph_metric_results", UNSET)
        graph_metric_results: QueryResultBaseGraphMetricResults | Unset
        if isinstance(_graph_metric_results, Unset):
            graph_metric_results = UNSET
        else:
            graph_metric_results = QueryResultBaseGraphMetricResults.from_dict(_graph_metric_results)

        _profile = d.pop("profile", UNSET)
        profile: QueryProfile | Unset
        if isinstance(_profile, Unset):
            profile = UNSET
        else:
            profile = QueryProfile.from_dict(_profile)

        error = d.pop("error", UNSET)

        table = d.pop("table", UNSET)

        _graph_results = d.pop("graph_results", UNSET)
        graph_results: GraphQueryResults | Unset
        if isinstance(_graph_results, Unset):
            graph_results = UNSET
        else:
            graph_results = GraphQueryResults.from_dict(_graph_results)

        query_result = cls(
            took=took,
            status=status,
            resolved_indexes=resolved_indexes,
            source_ranking=source_ranking,
            next_source_cursor=next_source_cursor,
            remote_snapshot=remote_snapshot,
            consistency=consistency,
            freshness=freshness,
            revision_token=revision_token,
            shard_reads=shard_reads,
            live_read=live_read,
            evaluation=evaluation,
            hits=hits,
            aggregations=aggregations,
            graph_metric_results=graph_metric_results,
            profile=profile,
            error=error,
            table=table,
            graph_results=graph_results,
        )

        query_result.additional_properties = d
        return query_result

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
