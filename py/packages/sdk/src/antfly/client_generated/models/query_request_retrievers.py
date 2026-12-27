from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

if TYPE_CHECKING:
    from ..models.query_retriever import QueryRetriever


T = TypeVar("T", bound="QueryRequestRetrievers")


@_attrs_define
class QueryRequestRetrievers:
    """Named ranked sources. Each retriever produces one ranked list; with several,
    `fusion` combines them. When retrievers are present, `query` decides
    membership only and never scores. Replaces `full_text_search`,
    `full_text_index`, `semantic_search`, `embeddings`, `indexes`,
    `embedding_template`, `search_effort`, `distance_under`, `distance_over`,
    `index_distance_bounds` and `graph_metric`, which remain accepted as aliases through v0.4 but may
    not be combined with `retrievers`. Graph operations reference a
    retriever's list as `$retrievers.<name>`.

        Example:
            {'title_and_body': {'text': {'query': {'match': {'field': 'body', 'text': 'raft snapshots'}}}}, 'body_vectors':
                {'semantic': {'index': 'body_embedding', 'text': 'raft snapshots', 'k': 100}}}

    """

    additional_properties: dict[str, QueryRetriever] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:

        field_dict: dict[str, Any] = {}
        for prop_name, prop in self.additional_properties.items():
            field_dict[prop_name] = prop.to_dict()

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.query_retriever import QueryRetriever

        d = dict(src_dict)
        query_request_retrievers = cls()

        additional_properties = {}
        for prop_name, prop_dict in d.items():
            additional_property = QueryRetriever.from_dict(prop_dict)

            additional_properties[prop_name] = additional_property

        query_request_retrievers.additional_properties = additional_properties
        return query_request_retrievers

    @property
    def additional_keys(self) -> list[str]:
        return list(self.additional_properties.keys())

    def __getitem__(self, key: str) -> QueryRetriever:
        return self.additional_properties[key]

    def __setitem__(self, key: str, value: QueryRetriever) -> None:
        self.additional_properties[key] = value

    def __delitem__(self, key: str) -> None:
        del self.additional_properties[key]

    def __contains__(self, key: str) -> bool:
        return key in self.additional_properties
