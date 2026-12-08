from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.sql_managed_write_request_action import SQLManagedWriteRequestAction
from ..types import UNSET, Unset

T = TypeVar("T", bound="SQLManagedWriteRequest")


@_attrs_define
class SQLManagedWriteRequest:
    """Optional receipt protocol for a single exact-key autocommit write
    to an enrolled protected relational table. Use the same statement
    text, positional scalar values and namespace on every request.
    Omit session_id, connection_id and read_requirements.

        Attributes:
            action (SQLManagedWriteRequestAction): Prepare returns a ticket without executing SQL. Execute submits the write
                or returns its recorded result. Observe resolves the ticket without submitting the write.
            ticket (str | Unset): Ticket returned by prepare. Required for execute and observe. Omit for prepare.
    """

    action: SQLManagedWriteRequestAction
    ticket: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        action = self.action.value

        ticket = self.ticket

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "action": action,
            }
        )
        if ticket is not UNSET:
            field_dict["ticket"] = ticket

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        action = SQLManagedWriteRequestAction(d.pop("action"))

        ticket = d.pop("ticket", UNSET)

        sql_managed_write_request = cls(
            action=action,
            ticket=ticket,
        )

        return sql_managed_write_request
