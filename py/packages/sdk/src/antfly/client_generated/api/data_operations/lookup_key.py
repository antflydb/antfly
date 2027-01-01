from http import HTTPStatus
from typing import Any, cast
from urllib.parse import quote

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.artifact_view import ArtifactView
from ...models.error import Error
from ...models.lookup_key_consistency import LookupKeyConsistency
from ...models.lookup_key_response_200 import LookupKeyResponse200
from ...types import UNSET, Response, Unset


def _get_kwargs(
    table_name: str,
    key: str,
    *,
    fields: str | Unset = UNSET,
    artifact_view: ArtifactView | Unset = UNSET,
    consistency: LookupKeyConsistency | Unset = LookupKeyConsistency.READ_INDEX,
    decrypt: bool | Unset = False,
    filter_query: str | Unset = UNSET,
) -> dict[str, Any]:

    params: dict[str, Any] = {}

    params["fields"] = fields

    json_artifact_view: str | Unset = UNSET
    if not isinstance(artifact_view, Unset):
        json_artifact_view = artifact_view.value

    params["artifact_view"] = json_artifact_view

    json_consistency: str | Unset = UNSET
    if not isinstance(consistency, Unset):
        json_consistency = consistency.value

    params["consistency"] = json_consistency

    params["decrypt"] = decrypt

    params["filter_query"] = filter_query

    params = {k: v for k, v in params.items() if v is not UNSET and v is not None}

    _kwargs: dict[str, Any] = {
        "method": "get",
        "url": "/db/v1/tables/{table_name}/documents/{key}".format(
            table_name=quote(str(table_name), safe=""),
            key=quote(str(key), safe=""),
        ),
        "params": params,
    }

    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Any | Error | LookupKeyResponse200 | None:
    if response.status_code == 200:
        response_200 = LookupKeyResponse200.from_dict(response.json())

        return response_200

    if response.status_code == 400:
        response_400 = Error.from_dict(response.json())

        return response_400

    if response.status_code == 403:
        response_403 = cast(Any, None)
        return response_403

    if response.status_code == 404:
        response_404 = Error.from_dict(response.json())

        return response_404

    if response.status_code == 500:
        response_500 = Error.from_dict(response.json())

        return response_500

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[Any | Error | LookupKeyResponse200]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    table_name: str,
    key: str,
    *,
    client: AuthenticatedClient,
    fields: str | Unset = UNSET,
    artifact_view: ArtifactView | Unset = UNSET,
    consistency: LookupKeyConsistency | Unset = LookupKeyConsistency.READ_INDEX,
    decrypt: bool | Unset = False,
    filter_query: str | Unset = UNSET,
) -> Response[Any | Error | LookupKeyResponse200]:
    """Retrieve a document by key

    Args:
        table_name (str):
        key (str):
        fields (str | Unset):
        artifact_view (ArtifactView | Unset): Rendering of selected `_artifacts` and `_chunks`.
            `seed` emits exactly
            the artifact seed write shapes, vectors included, and omits descriptive
            and internal fields. Document extraction assets export their extracted
            text. Outputs without a seed write shape (explicit external vectors,
            unit-scoped extraction children) are omitted.
        consistency (LookupKeyConsistency | Unset):  Default: LookupKeyConsistency.READ_INDEX.
        decrypt (bool | Unset):  Default: False.
        filter_query (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | Error | LookupKeyResponse200]
    """

    kwargs = _get_kwargs(
        table_name=table_name,
        key=key,
        fields=fields,
        artifact_view=artifact_view,
        consistency=consistency,
        decrypt=decrypt,
        filter_query=filter_query,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    table_name: str,
    key: str,
    *,
    client: AuthenticatedClient,
    fields: str | Unset = UNSET,
    artifact_view: ArtifactView | Unset = UNSET,
    consistency: LookupKeyConsistency | Unset = LookupKeyConsistency.READ_INDEX,
    decrypt: bool | Unset = False,
    filter_query: str | Unset = UNSET,
) -> Any | Error | LookupKeyResponse200 | None:
    """Retrieve a document by key

    Args:
        table_name (str):
        key (str):
        fields (str | Unset):
        artifact_view (ArtifactView | Unset): Rendering of selected `_artifacts` and `_chunks`.
            `seed` emits exactly
            the artifact seed write shapes, vectors included, and omits descriptive
            and internal fields. Document extraction assets export their extracted
            text. Outputs without a seed write shape (explicit external vectors,
            unit-scoped extraction children) are omitted.
        consistency (LookupKeyConsistency | Unset):  Default: LookupKeyConsistency.READ_INDEX.
        decrypt (bool | Unset):  Default: False.
        filter_query (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | Error | LookupKeyResponse200
    """

    return sync_detailed(
        table_name=table_name,
        key=key,
        client=client,
        fields=fields,
        artifact_view=artifact_view,
        consistency=consistency,
        decrypt=decrypt,
        filter_query=filter_query,
    ).parsed


async def asyncio_detailed(
    table_name: str,
    key: str,
    *,
    client: AuthenticatedClient,
    fields: str | Unset = UNSET,
    artifact_view: ArtifactView | Unset = UNSET,
    consistency: LookupKeyConsistency | Unset = LookupKeyConsistency.READ_INDEX,
    decrypt: bool | Unset = False,
    filter_query: str | Unset = UNSET,
) -> Response[Any | Error | LookupKeyResponse200]:
    """Retrieve a document by key

    Args:
        table_name (str):
        key (str):
        fields (str | Unset):
        artifact_view (ArtifactView | Unset): Rendering of selected `_artifacts` and `_chunks`.
            `seed` emits exactly
            the artifact seed write shapes, vectors included, and omits descriptive
            and internal fields. Document extraction assets export their extracted
            text. Outputs without a seed write shape (explicit external vectors,
            unit-scoped extraction children) are omitted.
        consistency (LookupKeyConsistency | Unset):  Default: LookupKeyConsistency.READ_INDEX.
        decrypt (bool | Unset):  Default: False.
        filter_query (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | Error | LookupKeyResponse200]
    """

    kwargs = _get_kwargs(
        table_name=table_name,
        key=key,
        fields=fields,
        artifact_view=artifact_view,
        consistency=consistency,
        decrypt=decrypt,
        filter_query=filter_query,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    table_name: str,
    key: str,
    *,
    client: AuthenticatedClient,
    fields: str | Unset = UNSET,
    artifact_view: ArtifactView | Unset = UNSET,
    consistency: LookupKeyConsistency | Unset = LookupKeyConsistency.READ_INDEX,
    decrypt: bool | Unset = False,
    filter_query: str | Unset = UNSET,
) -> Any | Error | LookupKeyResponse200 | None:
    """Retrieve a document by key

    Args:
        table_name (str):
        key (str):
        fields (str | Unset):
        artifact_view (ArtifactView | Unset): Rendering of selected `_artifacts` and `_chunks`.
            `seed` emits exactly
            the artifact seed write shapes, vectors included, and omits descriptive
            and internal fields. Document extraction assets export their extracted
            text. Outputs without a seed write shape (explicit external vectors,
            unit-scoped extraction children) are omitted.
        consistency (LookupKeyConsistency | Unset):  Default: LookupKeyConsistency.READ_INDEX.
        decrypt (bool | Unset):  Default: False.
        filter_query (str | Unset):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | Error | LookupKeyResponse200
    """

    return (
        await asyncio_detailed(
            table_name=table_name,
            key=key,
            client=client,
            fields=fields,
            artifact_view=artifact_view,
            consistency=consistency,
            decrypt=decrypt,
            filter_query=filter_query,
        )
    ).parsed
