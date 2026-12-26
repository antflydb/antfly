from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..models.sqlddl_receipt_state import SQLDDLReceiptState
from ..types import UNSET, Unset

T = TypeVar("T", bound="SQLDDLReceipt")


@_attrs_define
class SQLDDLReceipt:
    """Durable DDL operation receipt. admission_unknown means admission has
    not been confirmed; retain the matching restore job, FK publication ID,
    index publication token, or schema validation token and reconcile its
    status without replaying DDL.
    Pending means a durable operation was admitted, not necessarily that its
    successor schema is published. Invalid means declaration validation failed.
    Do not replay either. For an index build, observe the exact publication
    token. For validation-only schema changes, observe the exact schema
    validation token; otherwise inspect its restore job or table constraint status using
    this immutable table identity and schema generation. A later generation
    may supersede the completed operation.

        Attributes:
            database (str):
            namespace (str):
            table (str):
            table_id (str):
            schema_version (int):
            state (SQLDDLReceiptState):
            diagnostic (str | Unset):
            restore_job_id (str | Unset): Native staging job for an atomic schema rewrite or TRUNCATE generation barrier.
                table_id identifies the source generation. Poll the job; pending or admission_unknown is not completed DDL and
                must not be replayed.
            idempotency_key (str | Unset): Durable retry identity for a schema rewrite or managed enrollment. For a schema
                rewrite, retain it with restore_job_id for status checks. For managed enrollment, reuse this value in the exact
                CREATE TABLE statement to resume the reservation.
            fk_generation_publication_id (str | Unset): Immutable FK-generation publication identity. Retain it when
                admission is unknown or activation remains pending; do not replay DDL.
            index_publication_token (str | Unset): Opaque versioned recovery handle binding a metadata incarnation,
                immutable table identity, publication ID and plan commitment. This is not authentication or permission to
                execute, cancel, adopt a root or replay DDL. Retain it before admission and use current table authorization when
                observing the publication.
            schema_validation_token (str | Unset): Opaque immutable validation-only schema job identity. Retain it across
                timeouts or lost replies and observe its exact status without replaying DDL. It grants no authorization.
            enrolled_file_id (str | Unset): Authenticated physical Lite file ID recorded when a managed table becomes ready.
                Stable snapshots and wrapping-key rotation preserve this ID.
            managed_installation_digest (str | Unset): Authenticated digest of the published distributed managed table
                installation across all enrolled shards and replicas.
    """

    database: str
    namespace: str
    table: str
    table_id: str
    schema_version: int
    state: SQLDDLReceiptState
    diagnostic: str | Unset = UNSET
    restore_job_id: str | Unset = UNSET
    idempotency_key: str | Unset = UNSET
    fk_generation_publication_id: str | Unset = UNSET
    index_publication_token: str | Unset = UNSET
    schema_validation_token: str | Unset = UNSET
    enrolled_file_id: str | Unset = UNSET
    managed_installation_digest: str | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        database = self.database

        namespace = self.namespace

        table = self.table

        table_id = self.table_id

        schema_version = self.schema_version

        state = self.state.value

        diagnostic = self.diagnostic

        restore_job_id = self.restore_job_id

        idempotency_key = self.idempotency_key

        fk_generation_publication_id = self.fk_generation_publication_id

        index_publication_token = self.index_publication_token

        schema_validation_token = self.schema_validation_token

        enrolled_file_id = self.enrolled_file_id

        managed_installation_digest = self.managed_installation_digest

        field_dict: dict[str, Any] = {}

        field_dict.update(
            {
                "database": database,
                "namespace": namespace,
                "table": table,
                "table_id": table_id,
                "schema_version": schema_version,
                "state": state,
            }
        )
        if diagnostic is not UNSET:
            field_dict["diagnostic"] = diagnostic
        if restore_job_id is not UNSET:
            field_dict["restore_job_id"] = restore_job_id
        if idempotency_key is not UNSET:
            field_dict["idempotency_key"] = idempotency_key
        if fk_generation_publication_id is not UNSET:
            field_dict["fk_generation_publication_id"] = fk_generation_publication_id
        if index_publication_token is not UNSET:
            field_dict["index_publication_token"] = index_publication_token
        if schema_validation_token is not UNSET:
            field_dict["schema_validation_token"] = schema_validation_token
        if enrolled_file_id is not UNSET:
            field_dict["enrolled_file_id"] = enrolled_file_id
        if managed_installation_digest is not UNSET:
            field_dict["managed_installation_digest"] = managed_installation_digest

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        database = d.pop("database")

        namespace = d.pop("namespace")

        table = d.pop("table")

        table_id = d.pop("table_id")

        schema_version = d.pop("schema_version")

        state = SQLDDLReceiptState(d.pop("state"))

        diagnostic = d.pop("diagnostic", UNSET)

        restore_job_id = d.pop("restore_job_id", UNSET)

        idempotency_key = d.pop("idempotency_key", UNSET)

        fk_generation_publication_id = d.pop("fk_generation_publication_id", UNSET)

        index_publication_token = d.pop("index_publication_token", UNSET)

        schema_validation_token = d.pop("schema_validation_token", UNSET)

        enrolled_file_id = d.pop("enrolled_file_id", UNSET)

        managed_installation_digest = d.pop("managed_installation_digest", UNSET)

        sqlddl_receipt = cls(
            database=database,
            namespace=namespace,
            table=table,
            table_id=table_id,
            schema_version=schema_version,
            state=state,
            diagnostic=diagnostic,
            restore_job_id=restore_job_id,
            idempotency_key=idempotency_key,
            fk_generation_publication_id=fk_generation_publication_id,
            index_publication_token=index_publication_token,
            schema_validation_token=schema_validation_token,
            enrolled_file_id=enrolled_file_id,
            managed_installation_digest=managed_installation_digest,
        )

        return sqlddl_receipt
