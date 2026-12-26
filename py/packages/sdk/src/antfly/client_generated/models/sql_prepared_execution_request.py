from __future__ import annotations

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, TypeVar, cast

from attrs import define as _attrs_define

from ..types import UNSET, Unset

if TYPE_CHECKING:
    from ..models.read_requirements import ReadRequirements
    from ..models.sql_managed_write_request import SQLManagedWriteRequest


T = TypeVar("T", bound="SQLPreparedExecutionRequest")


@_attrs_define
class SQLPreparedExecutionRequest:
    """
    Attributes:
        read_requirements (ReadRequirements | Unset): Freshness requirements for writable Iceberg reads. Search supports
            accepted and published (default accepted); SQL supports accepted and committed (default committed). Unsupported
            visibility modes fail explicitly. A pinned transaction snapshot never advances to satisfy a newer receipt.
        managed_write (SQLManagedWriteRequest | Unset): Optional receipt protocol for a single exact-key autocommit
            write
            to an enrolled protected relational table. Use the same statement
            text, positional scalar values and namespace on every request.
            Omit session_id, connection_id and read_requirements.
        parameters (list[Any] | Unset):
        limit (int | Unset):  Default: 128.
        session_id (str | Unset): Optional durable transaction session. Required when the resource was prepared against
            a session; otherwise independent of the prepared resource lifetime.
        connection_id (str | Unset): Required for a connection-bound resource; DISCARD ALL closes it without affecting
            other clients' resources.
    """

    read_requirements: ReadRequirements | Unset = UNSET
    managed_write: SQLManagedWriteRequest | Unset = UNSET
    parameters: list[Any] | Unset = UNSET
    limit: int | Unset = 128
    session_id: str | Unset = UNSET
    connection_id: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        read_requirements: dict[str, Any] | Unset = UNSET
        if not isinstance(self.read_requirements, Unset):
            read_requirements = self.read_requirements.to_dict()

        managed_write: dict[str, Any] | Unset = UNSET
        if not isinstance(self.managed_write, Unset):
            managed_write = self.managed_write.to_dict()

        parameters: list[Any] | Unset = UNSET
        if not isinstance(self.parameters, Unset):
            parameters = self.parameters

        limit = self.limit

        session_id = self.session_id

        connection_id = self.connection_id

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if read_requirements is not UNSET:
            field_dict["read_requirements"] = read_requirements
        if managed_write is not UNSET:
            field_dict["managed_write"] = managed_write
        if parameters is not UNSET:
            field_dict["parameters"] = parameters
        if limit is not UNSET:
            field_dict["limit"] = limit
        if session_id is not UNSET:
            field_dict["session_id"] = session_id
        if connection_id is not UNSET:
            field_dict["connection_id"] = connection_id

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        from ..models.read_requirements import ReadRequirements
        from ..models.sql_managed_write_request import SQLManagedWriteRequest

        d = dict(src_dict)
        _read_requirements = d.pop("read_requirements", UNSET)
        read_requirements: ReadRequirements | Unset
        if isinstance(_read_requirements, Unset):
            read_requirements = UNSET
        else:
            read_requirements = ReadRequirements.from_dict(_read_requirements)

        _managed_write = d.pop("managed_write", UNSET)
        managed_write: SQLManagedWriteRequest | Unset
        if isinstance(_managed_write, Unset):
            managed_write = UNSET
        else:
            managed_write = SQLManagedWriteRequest.from_dict(_managed_write)

        parameters = cast(list[Any], d.pop("parameters", UNSET))

        limit = d.pop("limit", UNSET)

        session_id = d.pop("session_id", UNSET)

        connection_id = d.pop("connection_id", UNSET)

        sql_prepared_execution_request = cls(
            read_requirements=read_requirements,
            managed_write=managed_write,
            parameters=parameters,
            limit=limit,
            session_id=session_id,
            connection_id=connection_id,
        )

        return sql_prepared_execution_request
