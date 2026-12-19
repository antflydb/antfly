from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.sql_managed_write_result_outcome import SQLManagedWriteResultOutcome
from ..models.sql_managed_write_result_state import SQLManagedWriteResultState
from ..types import UNSET, Unset

T = TypeVar("T", bound="SQLManagedWriteResult")


@_attrs_define
class SQLManagedWriteResult:
    """
    Attributes:
        state (SQLManagedWriteResultState): An unknown receipt leaves open whether a submission may still commit.
        ticket (str | Unset): Ticket to retain before submitting the write. Present on preparation.
        term (str | Unset): Original committed Raft term as a decimal string.
        index (str | Unset): Original committed Raft index as a decimal string.
        outcome (SQLManagedWriteResultOutcome | Unset): Original terminal result when the state is committed.
    """

    state: SQLManagedWriteResultState
    ticket: str | Unset = UNSET
    term: str | Unset = UNSET
    index: str | Unset = UNSET
    outcome: SQLManagedWriteResultOutcome | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        state = self.state.value

        ticket = self.ticket

        term = self.term

        index = self.index

        outcome: str | Unset = UNSET
        if not isinstance(self.outcome, Unset):
            outcome = self.outcome.value

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "state": state,
            }
        )
        if ticket is not UNSET:
            field_dict["ticket"] = ticket
        if term is not UNSET:
            field_dict["term"] = term
        if index is not UNSET:
            field_dict["index"] = index
        if outcome is not UNSET:
            field_dict["outcome"] = outcome

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        state = SQLManagedWriteResultState(d.pop("state"))

        ticket = d.pop("ticket", UNSET)

        term = d.pop("term", UNSET)

        index = d.pop("index", UNSET)

        _outcome = d.pop("outcome", UNSET)
        outcome: SQLManagedWriteResultOutcome | Unset
        if isinstance(_outcome, Unset):
            outcome = UNSET
        else:
            outcome = SQLManagedWriteResultOutcome(_outcome)

        sql_managed_write_result = cls(
            state=state,
            ticket=ticket,
            term=term,
            index=index,
            outcome=outcome,
        )

        return sql_managed_write_result
