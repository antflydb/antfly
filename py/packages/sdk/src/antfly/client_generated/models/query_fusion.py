from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.merge_strategy import MergeStrategy
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.query_fusion_weights import QueryFusionWeights
    from ..models.query_source_fusion import QuerySourceFusion


T = TypeVar("T", bound="QueryFusion")


@_attrs_define
class QueryFusion:
    """Combines retriever lists; replaces `merge_config`.

    Attributes:
        method (MergeStrategy | Unset): Strategy for fusing the ranked lists of a query: the full-text list and one list
            per
            selected embedding index.
            rrf: Reciprocal Rank Fusion - combines scores using reciprocal rank formula
            rsf: Relative Score Fusion - normalizes scores by min/max within a window and combines weighted scores
        k (float | Unset): RRF rank constant (1/(k+rank)); defaults to 60.
        window_size (int | Unset): RSF normalization window; defaults to `limit`.
        weights (QueryFusionWeights | Unset): Weights keyed by retriever name; unspecified retrievers weigh 1.0.
        sources (QuerySourceFusion | Unset): Global queries over composed `source` lists only. Each source table fuses
            its
            own retrievers with the rest of `fusion` and keeps its own ranking, because a
            retriever names that table's index and its scores mean nothing to another
            table. This stage then interleaves the per-source lists by reciprocal rank,
            weight / (60 + rank), where rank counts visible hits in that source. Replaces
            `source_ranking: "rrf"` (equal weights), which may not be combined with it.
    """

    method: MergeStrategy | Unset = UNSET
    k: float | Unset = UNSET
    window_size: int | Unset = UNSET
    weights: QueryFusionWeights | Unset = UNSET
    sources: QuerySourceFusion | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        method: str | Unset = UNSET
        if not isinstance(self.method, Unset):
            method = self.method.value

        k = self.k

        window_size = self.window_size

        weights: dict[str, Any] | Unset = UNSET
        if not isinstance(self.weights, Unset):
            weights = self.weights.to_dict()

        sources: dict[str, Any] | Unset = UNSET
        if not isinstance(self.sources, Unset):
            sources = self.sources.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if method is not UNSET:
            field_dict["method"] = method
        if k is not UNSET:
            field_dict["k"] = k
        if window_size is not UNSET:
            field_dict["window_size"] = window_size
        if weights is not UNSET:
            field_dict["weights"] = weights
        if sources is not UNSET:
            field_dict["sources"] = sources

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_fusion_weights import QueryFusionWeights
        from ..models.query_source_fusion import QuerySourceFusion

        d = dict(src_dict)
        _method = d.pop("method", UNSET)
        method: MergeStrategy | Unset
        if isinstance(_method, Unset):
            method = UNSET
        else:
            method = MergeStrategy(_method)

        k = d.pop("k", UNSET)

        window_size = d.pop("window_size", UNSET)

        _weights = d.pop("weights", UNSET)
        weights: QueryFusionWeights | Unset
        if isinstance(_weights, Unset):
            weights = UNSET
        else:
            weights = QueryFusionWeights.from_dict(_weights)

        _sources = d.pop("sources", UNSET)
        sources: QuerySourceFusion | Unset
        if isinstance(_sources, Unset):
            sources = UNSET
        else:
            sources = QuerySourceFusion.from_dict(_sources)

        query_fusion = cls(
            method=method,
            k=k,
            window_size=window_size,
            weights=weights,
            sources=sources,
        )

        return query_fusion
