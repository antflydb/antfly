from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="SemanticRetriever")


@_attrs_define
class SemanticRetriever:
    """Exactly one of `text` or `vector`. Every semantic retriever in a request shares one query text and the same
    template, effort and distance bounds.

        Attributes:
            index (str | Unset): Embedding index to search. When omitted, Antfly binds the table's only eligible
                embeddings index: for `text`, a managed (non-external) index that can embed the
                query, dense before sparse; for `vector`, an index whose `dimension` matches the
                vector. No eligible index is 400 `semantic_index_required`; several are 400
                `ambiguous_semantic_index` listing `candidates`. Antfly never guesses between
                indexes and never falls back to full-text scoring. Embedded Lite requires it.
            text (str | Unset): Query text embedded with the index's embedder.
            vector (list[float] | Unset): Precomputed query vector.
            k (int | Unset): Nearest neighbors this list contributes; defaults to the candidate window.
            template (str | Unset): Handlebars template for multimodal query embedding; replaces `embedding_template`.
            effort (float | Unset): Recall and latency tradeoff; replaces `search_effort`.
            max_distance (float | Unset): Exclude results farther than this; replaces `distance_under`.
            min_distance (float | Unset): Exclude results closer than this; replaces `distance_over`.
    """

    index: str | Unset = UNSET
    text: str | Unset = UNSET
    vector: list[float] | Unset = UNSET
    k: int | Unset = UNSET
    template: str | Unset = UNSET
    effort: float | Unset = UNSET
    max_distance: float | Unset = UNSET
    min_distance: float | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        index = self.index

        text = self.text

        vector: list[float] | Unset = UNSET
        if not isinstance(self.vector, Unset):
            vector = self.vector

        k = self.k

        template = self.template

        effort = self.effort

        max_distance = self.max_distance

        min_distance = self.min_distance

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if index is not UNSET:
            field_dict["index"] = index
        if text is not UNSET:
            field_dict["text"] = text
        if vector is not UNSET:
            field_dict["vector"] = vector
        if k is not UNSET:
            field_dict["k"] = k
        if template is not UNSET:
            field_dict["template"] = template
        if effort is not UNSET:
            field_dict["effort"] = effort
        if max_distance is not UNSET:
            field_dict["max_distance"] = max_distance
        if min_distance is not UNSET:
            field_dict["min_distance"] = min_distance

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        index = d.pop("index", UNSET)

        text = d.pop("text", UNSET)

        vector = cast(list[float], d.pop("vector", UNSET))

        k = d.pop("k", UNSET)

        template = d.pop("template", UNSET)

        effort = d.pop("effort", UNSET)

        max_distance = d.pop("max_distance", UNSET)

        min_distance = d.pop("min_distance", UNSET)

        semantic_retriever = cls(
            index=index,
            text=text,
            vector=vector,
            k=k,
            template=template,
            effort=effort,
            max_distance=max_distance,
            min_distance=min_distance,
        )

        return semantic_retriever
