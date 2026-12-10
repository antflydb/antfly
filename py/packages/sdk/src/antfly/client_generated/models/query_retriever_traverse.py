from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define
from attrs import field as _attrs_field

T = TypeVar("T", bound="QueryRetrieverTraverse")


@_attrs_define
class QueryRetrieverTraverse:
    """Ranked traversal: GraphTraversal fields plus `index`. `start` must be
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

    """

    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        query_retriever_traverse = cls()

        query_retriever_traverse.additional_properties = d
        return query_retriever_traverse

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
