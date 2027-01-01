from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar, cast

from attrs import define as _attrs_define
from attrs import field as _attrs_field

from ..models.agent_proof_status import AgentProofStatus
from ..types import UNSET, Unset

T = TypeVar("T", bound="AgentProof")


@_attrs_define
class AgentProof:
    """Experimental. Outcome of the `reason` tool for this run. A proof records the
    query the model ran in support of its answer and the rows the engine bound for
    it. It does not verify that the stored facts are correct, nor that the answer
    follows from the rows. The shape may change while experimental.

        Attributes:
            status (AgentProofStatus): - proven: a query the model ran in support of its answer bound at least one row;
                `query`, `columns` and `bindings` describe it. Exploration queries never count.
                - not_proven: no supporting query bound a row. The answer, if any, came from exploration rows or ordinary
                retrieval.
                - incomplete: no supporting query bound a row and a query stopped at an execution budget, so an empty result
                says nothing about absence.
            graph (str): Graph the queries ran against.
            query (str | Unset): The Cypher query whose result is reported. Absent when no query executed.
            columns (list[str] | Unset): Result column names of the reported query.
            bindings (list[list[Any]] | Unset): Rows bound by the reported query, one array per row in column order. May be
                truncated.
            truncated (bool | Unset): True when `bindings` omits rows to stay within the result limit.
            attempts (int | Unset): Number of queries the model submitted, including exploration and rejected ones.
    """

    status: AgentProofStatus
    graph: str
    query: str | Unset = UNSET
    columns: list[str] | Unset = UNSET
    bindings: list[list[Any]] | Unset = UNSET
    truncated: bool | Unset = UNSET
    attempts: int | Unset = UNSET
    additional_properties: dict[str, Any] = _attrs_field(init=False, factory=dict)

    def to_dict(self) -> dict[str, Any]:
        status = self.status.value

        graph = self.graph

        query = self.query

        columns: list[str] | Unset = UNSET
        if not isinstance(self.columns, Unset):
            columns = self.columns

        bindings: list[list[Any]] | Unset = UNSET
        if not isinstance(self.bindings, Unset):
            bindings = []
            for bindings_item_data in self.bindings:
                bindings_item = bindings_item_data

                bindings.append(bindings_item)

        truncated = self.truncated

        attempts = self.attempts

        field_dict: dict[str, Any] = {}
        field_dict.update(self.additional_properties)
        field_dict.update(
            {
                "status": status,
                "graph": graph,
            }
        )
        if query is not UNSET:
            field_dict["query"] = query
        if columns is not UNSET:
            field_dict["columns"] = columns
        if bindings is not UNSET:
            field_dict["bindings"] = bindings
        if truncated is not UNSET:
            field_dict["truncated"] = truncated
        if attempts is not UNSET:
            field_dict["attempts"] = attempts

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        status = AgentProofStatus(d.pop("status"))

        graph = d.pop("graph")

        query = d.pop("query", UNSET)

        columns = cast(list[str], d.pop("columns", UNSET))

        _bindings = d.pop("bindings", UNSET)
        bindings: list[list[Any]] | Unset = UNSET
        if _bindings is not UNSET:
            bindings = []
            for bindings_item_data in _bindings:
                bindings_item = cast(list[Any], bindings_item_data)

                bindings.append(bindings_item)

        truncated = d.pop("truncated", UNSET)

        attempts = d.pop("attempts", UNSET)

        agent_proof = cls(
            status=status,
            graph=graph,
            query=query,
            columns=columns,
            bindings=bindings,
            truncated=truncated,
            attempts=attempts,
        )

        agent_proof.additional_properties = d
        return agent_proof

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
