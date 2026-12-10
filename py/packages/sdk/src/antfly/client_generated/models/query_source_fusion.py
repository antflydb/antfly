from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..models.query_source_fusion_method import QuerySourceFusionMethod
from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.query_source_fusion_weights import QuerySourceFusionWeights


T = TypeVar("T", bound="QuerySourceFusion")


@_attrs_define
class QuerySourceFusion:
    """Global queries over composed `source` lists only. Each source table fuses its
    own retrievers with the rest of `fusion` and keeps its own ranking, because a
    retriever names that table's index and its scores mean nothing to another
    table. This stage then interleaves the per-source lists by reciprocal rank,
    weight / (60 + rank), where rank counts visible hits in that source. Replaces
    `source_ranking: "rrf"` (equal weights), which may not be combined with it.

        Attributes:
            method (QuerySourceFusionMethod | Unset):
            weights (QuerySourceFusionWeights | Unset): Weights keyed by source table; unlisted sources weigh 1. Example:
                {'current': 2, 'history': 1}.
    """

    method: QuerySourceFusionMethod | Unset = UNSET
    weights: QuerySourceFusionWeights | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        method: str | Unset = UNSET
        if not isinstance(self.method, Unset):
            method = self.method.value

        weights: dict[str, Any] | Unset = UNSET
        if not isinstance(self.weights, Unset):
            weights = self.weights.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if method is not UNSET:
            field_dict["method"] = method
        if weights is not UNSET:
            field_dict["weights"] = weights

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_source_fusion_weights import QuerySourceFusionWeights

        d = dict(src_dict)
        _method = d.pop("method", UNSET)
        method: QuerySourceFusionMethod | Unset
        if isinstance(_method, Unset):
            method = UNSET
        else:
            method = QuerySourceFusionMethod(_method)

        _weights = d.pop("weights", UNSET)
        weights: QuerySourceFusionWeights | Unset
        if isinstance(_weights, Unset):
            weights = UNSET
        else:
            weights = QuerySourceFusionWeights.from_dict(_weights)

        query_source_fusion = cls(
            method=method,
            weights=weights,
        )

        return query_source_fusion
