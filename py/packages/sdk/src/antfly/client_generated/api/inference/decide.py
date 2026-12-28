from http import HTTPStatus
from typing import Any

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.generated_decide_request import GeneratedDecideRequest
from ...models.inference_decide_request import InferenceDecideRequest
from ...models.inference_decide_response import InferenceDecideResponse
from ...models.inference_error import InferenceError
from ...models.inference_transient_capacity_error import InferenceTransientCapacityError
from ...types import Response


def _get_kwargs(
    *,
    body: GeneratedDecideRequest | InferenceDecideRequest,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/ai/v1/decisions",
    }

    if isinstance(body, InferenceDecideRequest):
        _kwargs["json"] = body.to_dict()
    else:
        _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> InferenceDecideResponse | InferenceError | InferenceTransientCapacityError | None:
    if response.status_code == 200:
        response_200 = InferenceDecideResponse.from_dict(response.json())

        return response_200

    if response.status_code == 400:
        response_400 = InferenceError.from_dict(response.json())

        return response_400

    if response.status_code == 401:
        response_401 = InferenceError.from_dict(response.json())

        return response_401

    if response.status_code == 404:
        response_404 = InferenceError.from_dict(response.json())

        return response_404

    if response.status_code == 413:
        response_413 = InferenceError.from_dict(response.json())

        return response_413

    if response.status_code == 503:
        response_503 = InferenceTransientCapacityError.from_dict(response.json())

        return response_503

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[InferenceDecideResponse | InferenceError | InferenceTransientCapacityError]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient | Client,
    body: GeneratedDecideRequest | InferenceDecideRequest,
) -> Response[InferenceDecideResponse | InferenceError | InferenceTransientCapacityError]:
    """Answer named decision questions

     Execute text or multimodal evidence through named deciders, or an ordered batch of evidence items.
    Hosted typed deciders and qualified constrained generators accept text and images per batch item.
    Generated native models must support both images and constrained output. On CUDA, Perplexity Decider
    v1.2 (Flash and 27B) and GLiDE-27B accept text strings and ordered user messages with text or up to
    eight inline still images per item. Other native trained and embedding deciders require text
    strings. Embedding similarity supports choice and multi_choice; trained decision models support
    choice, score and predicate. Answer variants distinguish trained probabilities from raw cosine
    similarities.

    Args:
        body (GeneratedDecideRequest | InferenceDecideRequest): A trained decider request or a
            constrained generator request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[InferenceDecideResponse | InferenceError | InferenceTransientCapacityError]
    """

    kwargs = _get_kwargs(
        body=body,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    *,
    client: AuthenticatedClient | Client,
    body: GeneratedDecideRequest | InferenceDecideRequest,
) -> InferenceDecideResponse | InferenceError | InferenceTransientCapacityError | None:
    """Answer named decision questions

     Execute text or multimodal evidence through named deciders, or an ordered batch of evidence items.
    Hosted typed deciders and qualified constrained generators accept text and images per batch item.
    Generated native models must support both images and constrained output. On CUDA, Perplexity Decider
    v1.2 (Flash and 27B) and GLiDE-27B accept text strings and ordered user messages with text or up to
    eight inline still images per item. Other native trained and embedding deciders require text
    strings. Embedding similarity supports choice and multi_choice; trained decision models support
    choice, score and predicate. Answer variants distinguish trained probabilities from raw cosine
    similarities.

    Args:
        body (GeneratedDecideRequest | InferenceDecideRequest): A trained decider request or a
            constrained generator request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        InferenceDecideResponse | InferenceError | InferenceTransientCapacityError
    """

    return sync_detailed(
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient | Client,
    body: GeneratedDecideRequest | InferenceDecideRequest,
) -> Response[InferenceDecideResponse | InferenceError | InferenceTransientCapacityError]:
    """Answer named decision questions

     Execute text or multimodal evidence through named deciders, or an ordered batch of evidence items.
    Hosted typed deciders and qualified constrained generators accept text and images per batch item.
    Generated native models must support both images and constrained output. On CUDA, Perplexity Decider
    v1.2 (Flash and 27B) and GLiDE-27B accept text strings and ordered user messages with text or up to
    eight inline still images per item. Other native trained and embedding deciders require text
    strings. Embedding similarity supports choice and multi_choice; trained decision models support
    choice, score and predicate. Answer variants distinguish trained probabilities from raw cosine
    similarities.

    Args:
        body (GeneratedDecideRequest | InferenceDecideRequest): A trained decider request or a
            constrained generator request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[InferenceDecideResponse | InferenceError | InferenceTransientCapacityError]
    """

    kwargs = _get_kwargs(
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient | Client,
    body: GeneratedDecideRequest | InferenceDecideRequest,
) -> InferenceDecideResponse | InferenceError | InferenceTransientCapacityError | None:
    """Answer named decision questions

     Execute text or multimodal evidence through named deciders, or an ordered batch of evidence items.
    Hosted typed deciders and qualified constrained generators accept text and images per batch item.
    Generated native models must support both images and constrained output. On CUDA, Perplexity Decider
    v1.2 (Flash and 27B) and GLiDE-27B accept text strings and ordered user messages with text or up to
    eight inline still images per item. Other native trained and embedding deciders require text
    strings. Embedding similarity supports choice and multi_choice; trained decision models support
    choice, score and predicate. Answer variants distinguish trained probabilities from raw cosine
    similarities.

    Args:
        body (GeneratedDecideRequest | InferenceDecideRequest): A trained decider request or a
            constrained generator request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        InferenceDecideResponse | InferenceError | InferenceTransientCapacityError
    """

    return (
        await asyncio_detailed(
            client=client,
            body=body,
        )
    ).parsed
