from http import HTTPStatus
from typing import Any, cast
from urllib.parse import quote

import httpx

from ...._artifact_model import ARTIFACT_MODEL_MAX_RESPONSE_BYTES, artifact_model_reply
from ...._bounded_transport import bounded_request, bounded_request_async
from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.artifact_model_replacement import ArtifactModelReplacement
from ...models.document_artifact_reprocess_job import DocumentArtifactReprocessJob
from ...models.replace_artifact_model_response_200 import ReplaceArtifactModelResponse200
from ...types import Response


def _get_kwargs(
    table_name: str,
    artifact_name: str,
    *,
    body: ArtifactModelReplacement,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "patch",
        "url": "/db/v1/tables/{table_name}/artifacts/{artifact_name}/enrichment".format(
            table_name=quote(str(table_name), safe=""),
            artifact_name=quote(str(artifact_name), safe=""),
        ),
    }

    _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200 | None:
    if response.status_code == 200:
        response_200 = ReplaceArtifactModelResponse200.from_dict(
            artifact_model_reply(response.status_code, response.json())
        )

        return response_200

    if response.status_code == 202:
        response_202 = DocumentArtifactReprocessJob.from_dict(
            artifact_model_reply(response.status_code, response.json())
        )

        return response_202

    if response.status_code == 400:
        response_400 = cast(Any, None)
        return response_400

    if response.status_code == 404:
        response_404 = cast(Any, None)
        return response_404

    if response.status_code == 405:
        response_405 = cast(Any, None)
        return response_405

    if response.status_code == 409:
        response_409 = cast(Any, None)
        return response_409

    if response.status_code == 503:
        response_503 = cast(Any, None)
        return response_503

    if response.is_success or client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    table_name: str,
    artifact_name: str,
    *,
    client: AuthenticatedClient,
    body: ArtifactModelReplacement,
) -> Response[Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200]:
    """Replace a compatible artifact model

     Change the model used for subsequent invocations of an existing
    asset enrichment. The provider must match the installed
    connection. Preserves credentials, endpoint, recipe, accepted pages
    and reviewer decisions. A changed binding can optionally create a
    bounded, queued reprocess job. Advance it with the standard job API.
    Repeating an already applied change creates no new work.

    Args:
        table_name (str):
        artifact_name (str):
        body (ArtifactModelReplacement):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200]
    """

    kwargs = _get_kwargs(
        table_name=table_name,
        artifact_name=artifact_name,
        body=body,
    )

    response = bounded_request(
        client.get_httpx_client(),
        "Artifact replacement",
        ARTIFACT_MODEL_MAX_RESPONSE_BYTES,
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    table_name: str,
    artifact_name: str,
    *,
    client: AuthenticatedClient,
    body: ArtifactModelReplacement,
) -> Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200 | None:
    """Replace a compatible artifact model

     Change the model used for subsequent invocations of an existing
    asset enrichment. The provider must match the installed
    connection. Preserves credentials, endpoint, recipe, accepted pages
    and reviewer decisions. A changed binding can optionally create a
    bounded, queued reprocess job. Advance it with the standard job API.
    Repeating an already applied change creates no new work.

    Args:
        table_name (str):
        artifact_name (str):
        body (ArtifactModelReplacement):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200
    """

    return sync_detailed(
        table_name=table_name,
        artifact_name=artifact_name,
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    table_name: str,
    artifact_name: str,
    *,
    client: AuthenticatedClient,
    body: ArtifactModelReplacement,
) -> Response[Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200]:
    """Replace a compatible artifact model

     Change the model used for subsequent invocations of an existing
    asset enrichment. The provider must match the installed
    connection. Preserves credentials, endpoint, recipe, accepted pages
    and reviewer decisions. A changed binding can optionally create a
    bounded, queued reprocess job. Advance it with the standard job API.
    Repeating an already applied change creates no new work.

    Args:
        table_name (str):
        artifact_name (str):
        body (ArtifactModelReplacement):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200]
    """

    kwargs = _get_kwargs(
        table_name=table_name,
        artifact_name=artifact_name,
        body=body,
    )

    response = await bounded_request_async(
        client.get_async_httpx_client(), "Artifact replacement", ARTIFACT_MODEL_MAX_RESPONSE_BYTES, **kwargs
    )

    return _build_response(client=client, response=response)


async def asyncio(
    table_name: str,
    artifact_name: str,
    *,
    client: AuthenticatedClient,
    body: ArtifactModelReplacement,
) -> Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200 | None:
    """Replace a compatible artifact model

     Change the model used for subsequent invocations of an existing
    asset enrichment. The provider must match the installed
    connection. Preserves credentials, endpoint, recipe, accepted pages
    and reviewer decisions. A changed binding can optionally create a
    bounded, queued reprocess job. Advance it with the standard job API.
    Repeating an already applied change creates no new work.

    Args:
        table_name (str):
        artifact_name (str):
        body (ArtifactModelReplacement):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | DocumentArtifactReprocessJob | ReplaceArtifactModelResponse200
    """

    return (
        await asyncio_detailed(
            table_name=table_name,
            artifact_name=artifact_name,
            client=client,
            body=body,
        )
    ).parsed
