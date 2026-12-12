from http import HTTPStatus
from typing import Any, cast
from urllib.parse import quote

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.document_artifact_publication_failed_error import DocumentArtifactPublicationFailedError
from ...models.error import Error
from ...models.hierarchy_cursor_stale_error import HierarchyCursorStaleError
from ...models.query_dependency_error import QueryDependencyError
from ...models.query_request import QueryRequest
from ...models.query_responses import QueryResponses
from ...models.retained_query_snapshot_unavailable_error import RetainedQuerySnapshotUnavailableError
from ...models.topology_changed_error import TopologyChangedError
from ...types import File, Response


def _get_kwargs(
    database_name: str,
    namespace_name: str,
    table_name: str,
    *,
    body: QueryRequest | File,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/db/v1/databases/{database_name}/namespaces/{namespace_name}/tables/{table_name}/query".format(
            database_name=quote(str(database_name), safe=""),
            namespace_name=quote(str(namespace_name), safe=""),
            table_name=quote(str(table_name), safe=""),
        ),
    }

    if isinstance(body, QueryRequest):
        _kwargs["json"] = body.to_dict()

        headers["Content-Type"] = "application/json"
    if isinstance(body, File):
        _kwargs["content"] = body.payload

        headers["Content-Type"] = "application/x-ndjson"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> (
    Any
    | DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | Error
    | QueryDependencyError
    | QueryResponses
    | None
):
    if response.status_code == 200:
        response_200 = QueryResponses.from_dict(response.json())

        return response_200

    if response.status_code == 400:

        def _parse_response_400(data: object) -> Error | QueryDependencyError:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                response_400_type_0 = QueryDependencyError.from_dict(data)

                return response_400_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            response_400_type_1 = Error.from_dict(data)

            return response_400_type_1

        response_400 = _parse_response_400(response.json())

        return response_400

    if response.status_code == 404:

        def _parse_response_404(data: object) -> Error | QueryDependencyError:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                response_404_type_0 = QueryDependencyError.from_dict(data)

                return response_404_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            response_404_type_1 = Error.from_dict(data)

            return response_404_type_1

        response_404 = _parse_response_404(response.json())

        return response_404

    if response.status_code == 409:

        def _parse_response_409(
            data: object,
        ) -> (
            DocumentArtifactPublicationFailedError
            | HierarchyCursorStaleError
            | RetainedQuerySnapshotUnavailableError
            | TopologyChangedError
        ):
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_conflict_error_type_0 = HierarchyCursorStaleError.from_dict(data)

                return componentsschemas_query_conflict_error_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_conflict_error_type_1 = RetainedQuerySnapshotUnavailableError.from_dict(data)

                return componentsschemas_query_conflict_error_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_conflict_error_type_2 = TopologyChangedError.from_dict(data)

                return componentsschemas_query_conflict_error_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_query_conflict_error_type_3 = DocumentArtifactPublicationFailedError.from_dict(data)

            return componentsschemas_query_conflict_error_type_3

        response_409 = _parse_response_409(response.json())

        return response_409

    if response.status_code == 500:
        response_500 = Error.from_dict(response.json())

        return response_500

    if response.status_code == 501:
        response_501 = cast(Any, None)
        return response_501

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[
    Any
    | DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | Error
    | QueryDependencyError
    | QueryResponses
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
    body: QueryRequest | File,
) -> Response[
    Any
    | DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | Error
    | QueryDependencyError
    | QueryResponses
]:
    """Query an explicit namespace table

     Queries a table through an explicit database and namespace route. While storage APIs are still bare-
    table-name based, the server fails closed when the resolved catalog table does not map to a unique
    physical table name.

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (QueryRequest):
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | Error | QueryDependencyError | QueryResponses]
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
    body: QueryRequest | File,
) -> (
    Any
    | DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | Error
    | QueryDependencyError
    | QueryResponses
    | None
):
    """Query an explicit namespace table

     Queries a table through an explicit database and namespace route. While storage APIs are still bare-
    table-name based, the server fails closed when the resolved catalog table does not map to a unique
    physical table name.

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (QueryRequest):
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | Error | QueryDependencyError | QueryResponses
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
    body: QueryRequest | File,
) -> Response[
    Any
    | DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | Error
    | QueryDependencyError
    | QueryResponses
]:
    """Query an explicit namespace table

     Queries a table through an explicit database and namespace route. While storage APIs are still bare-
    table-name based, the server fails closed when the resolved catalog table does not map to a unique
    physical table name.

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (QueryRequest):
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | Error | QueryDependencyError | QueryResponses]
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
    body: QueryRequest | File,
) -> (
    Any
    | DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | Error
    | QueryDependencyError
    | QueryResponses
    | None
):
    """Query an explicit namespace table

     Queries a table through an explicit database and namespace route. While storage APIs are still bare-
    table-name based, the server fails closed when the resolved catalog table does not map to a unique
    physical table name.

    Args:
        database_name (str):
        namespace_name (str):
        table_name (str):
        body (QueryRequest):
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | Error | QueryDependencyError | QueryResponses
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
