from http import HTTPStatus
from typing import Any
from urllib.parse import quote

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.backup_already_exists_conflict import BackupAlreadyExistsConflict
from ...models.backup_decoder_unavailable_error import BackupDecoderUnavailableError
from ...models.backup_namespace_table_response_201 import BackupNamespaceTableResponse201
from ...models.backup_outcome_ambiguous_conflict import BackupOutcomeAmbiguousConflict
from ...models.backup_request import BackupRequest
from ...models.error import Error
from ...models.metadata_capability_unavailable_error import MetadataCapabilityUnavailableError
from ...models.metadata_leader_unavailable_error import MetadataLeaderUnavailableError
from ...models.table_catalog_changed_conflict import TableCatalogChangedConflict
from ...types import Response


def _get_kwargs(
    database_name: str,
    namespace_name: str,
    table_name: str,
    *,
    body: BackupRequest,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/db/v1/databases/{database_name}/namespaces/{namespace_name}/tables/{table_name}/backup".format(
            database_name=quote(str(database_name), safe=""),
            namespace_name=quote(str(namespace_name), safe=""),
            table_name=quote(str(table_name), safe=""),
        ),
    }

    _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> (
    BackupAlreadyExistsConflict
    | BackupOutcomeAmbiguousConflict
    | TableCatalogChangedConflict
    | BackupDecoderUnavailableError
    | MetadataCapabilityUnavailableError
    | MetadataLeaderUnavailableError
    | BackupNamespaceTableResponse201
    | Error
    | None
):
    if response.status_code == 201:
        response_201 = BackupNamespaceTableResponse201.from_dict(response.json())

        return response_201

    if response.status_code == 400:
        response_400 = Error.from_dict(response.json())

        return response_400

    if response.status_code == 404:
        response_404 = Error.from_dict(response.json())

        return response_404

    if response.status_code == 409:

        def _parse_response_409(
            data: object,
        ) -> BackupAlreadyExistsConflict | BackupOutcomeAmbiguousConflict | TableCatalogChangedConflict:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_table_backup_conflict_error_type_0 = BackupAlreadyExistsConflict.from_dict(data)

                return componentsschemas_table_backup_conflict_error_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_table_backup_conflict_error_type_1 = TableCatalogChangedConflict.from_dict(data)

                return componentsschemas_table_backup_conflict_error_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_table_backup_conflict_error_type_2 = BackupOutcomeAmbiguousConflict.from_dict(data)

            return componentsschemas_table_backup_conflict_error_type_2

        response_409 = _parse_response_409(response.json())

        return response_409

    if response.status_code == 500:
        response_500 = Error.from_dict(response.json())

        return response_500

    if response.status_code == 503:

        def _parse_response_503(
            data: object,
        ) -> BackupDecoderUnavailableError | MetadataCapabilityUnavailableError | MetadataLeaderUnavailableError:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_backup_metadata_unavailable_error_type_0 = (
                    MetadataCapabilityUnavailableError.from_dict(data)
                )

                return componentsschemas_backup_metadata_unavailable_error_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_backup_metadata_unavailable_error_type_1 = MetadataLeaderUnavailableError.from_dict(
                    data
                )

                return componentsschemas_backup_metadata_unavailable_error_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_backup_metadata_unavailable_error_type_2 = BackupDecoderUnavailableError.from_dict(data)

            return componentsschemas_backup_metadata_unavailable_error_type_2

        response_503 = _parse_response_503(response.json())

        return response_503

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[
    BackupAlreadyExistsConflict
    | BackupOutcomeAmbiguousConflict
    | TableCatalogChangedConflict
    | BackupDecoderUnavailableError
    | MetadataCapabilityUnavailableError
    | MetadataLeaderUnavailableError
    | BackupNamespaceTableResponse201
    | Error
]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    database_name: str,
    namespace_name: str,
    table_name: str,
    *,
    client: AuthenticatedClient,
    body: BackupRequest,
) -> Response[
    BackupAlreadyExistsConflict
    | BackupOutcomeAmbiguousConflict
    | TableCatalogChangedConflict
    | BackupDecoderUnavailableError
    | MetadataCapabilityUnavailableError
    | MetadataLeaderUnavailableError
    | BackupNamespaceTableResponse201
    | Error
]:
    """Backup an explicit namespace table

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (BackupRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[BackupAlreadyExistsConflict | BackupOutcomeAmbiguousConflict | TableCatalogChangedConflict | BackupDecoderUnavailableError | MetadataCapabilityUnavailableError | MetadataLeaderUnavailableError | BackupNamespaceTableResponse201 | Error]
    """

    kwargs = _get_kwargs(
        database_name=database_name,
        namespace_name=namespace_name,
        table_name=table_name,
        body=body,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    database_name: str,
    namespace_name: str,
    table_name: str,
    *,
    client: AuthenticatedClient,
    body: BackupRequest,
) -> (
    BackupAlreadyExistsConflict
    | BackupOutcomeAmbiguousConflict
    | TableCatalogChangedConflict
    | BackupDecoderUnavailableError
    | MetadataCapabilityUnavailableError
    | MetadataLeaderUnavailableError
    | BackupNamespaceTableResponse201
    | Error
    | None
):
    """Backup an explicit namespace table

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (BackupRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        BackupAlreadyExistsConflict | BackupOutcomeAmbiguousConflict | TableCatalogChangedConflict | BackupDecoderUnavailableError | MetadataCapabilityUnavailableError | MetadataLeaderUnavailableError | BackupNamespaceTableResponse201 | Error
    """

    return sync_detailed(
        database_name=database_name,
        namespace_name=namespace_name,
        table_name=table_name,
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    database_name: str,
    namespace_name: str,
    table_name: str,
    *,
    client: AuthenticatedClient,
    body: BackupRequest,
) -> Response[
    BackupAlreadyExistsConflict
    | BackupOutcomeAmbiguousConflict
    | TableCatalogChangedConflict
    | BackupDecoderUnavailableError
    | MetadataCapabilityUnavailableError
    | MetadataLeaderUnavailableError
    | BackupNamespaceTableResponse201
    | Error
]:
    """Backup an explicit namespace table

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (BackupRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[BackupAlreadyExistsConflict | BackupOutcomeAmbiguousConflict | TableCatalogChangedConflict | BackupDecoderUnavailableError | MetadataCapabilityUnavailableError | MetadataLeaderUnavailableError | BackupNamespaceTableResponse201 | Error]
    """

    kwargs = _get_kwargs(
        database_name=database_name,
        namespace_name=namespace_name,
        table_name=table_name,
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    database_name: str,
    namespace_name: str,
    table_name: str,
    *,
    client: AuthenticatedClient,
    body: BackupRequest,
) -> (
    BackupAlreadyExistsConflict
    | BackupOutcomeAmbiguousConflict
    | TableCatalogChangedConflict
    | BackupDecoderUnavailableError
    | MetadataCapabilityUnavailableError
    | MetadataLeaderUnavailableError
    | BackupNamespaceTableResponse201
    | Error
    | None
):
    """Backup an explicit namespace table

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (BackupRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        BackupAlreadyExistsConflict | BackupOutcomeAmbiguousConflict | TableCatalogChangedConflict | BackupDecoderUnavailableError | MetadataCapabilityUnavailableError | MetadataLeaderUnavailableError | BackupNamespaceTableResponse201 | Error
    """

    return (
        await asyncio_detailed(
            database_name=database_name,
            namespace_name=namespace_name,
            table_name=table_name,
            client=client,
            body=body,
        )
    ).parsed
