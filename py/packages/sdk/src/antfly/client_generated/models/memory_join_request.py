from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.memory_join_request_query import MemoryJoinRequestQuery
    from ..models.memory_recall_request import MemoryRecallRequest


T = TypeVar("T", bound="MemoryJoinRequest")


@_attrs_define
class MemoryJoinRequest:
    """
    Attributes:
        table (str):
        query (MemoryJoinRequestQuery):
        graph (str | Unset): Traversal name to join on node keys instead of hit IDs.
        claims (MemoryRecallRequest | Unset):
    """

    table: str
    query: MemoryJoinRequestQuery
    graph: str | Unset = UNSET
    claims: MemoryRecallRequest | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        table = self.table

        query = self.query.to_dict()

        graph = self.graph

        claims: dict[str, Any] | Unset = UNSET
        if not isinstance(self.claims, Unset):
            claims = self.claims.to_dict()

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "table": table,
                "query": query,
            }
        )
        if graph is not UNSET:
            field_dict["graph"] = graph
        if claims is not UNSET:
            field_dict["claims"] = claims

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.memory_join_request_query import MemoryJoinRequestQuery
        from ..models.memory_recall_request import MemoryRecallRequest

        d = dict(src_dict)
        table = d.pop("table")

        query = MemoryJoinRequestQuery.from_dict(d.pop("query"))

        graph = d.pop("graph", UNSET)

        _claims = d.pop("claims", UNSET)
        claims: MemoryRecallRequest | Unset
        if isinstance(_claims, Unset):
            claims = UNSET
        else:
            claims = MemoryRecallRequest.from_dict(_claims)

        memory_join_request = cls(
            table=table,
            query=query,
            graph=graph,
            claims=claims,
        )

        return memory_join_request
