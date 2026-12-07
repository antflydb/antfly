from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.text_retriever_query import TextRetrieverQuery


T = TypeVar("T", bound="TextRetriever")


@_attrs_define
class TextRetriever:
    """
    Attributes:
        query (TextRetrieverQuery): Scoring query tree (`match`, `match_phrase`, `multi_match`, `fuzzy`, `autocomplete`,
            `query_string`, `bool` with `should` and boosts). BM25 scores within one list add.
        index (str | Unset): Full-text index; defaults to the table's active full-text index.
    """

    query: TextRetrieverQuery
    index: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        query = self.query.to_dict()

        index = self.index

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "query": query,
            }
        )
        if index is not UNSET:
            field_dict["index"] = index

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.text_retriever_query import TextRetrieverQuery

        d = dict(src_dict)
        query = TextRetrieverQuery.from_dict(d.pop("query"))

        index = d.pop("index", UNSET)

        text_retriever = cls(
            query=query,
            index=index,
        )

        return text_retriever
