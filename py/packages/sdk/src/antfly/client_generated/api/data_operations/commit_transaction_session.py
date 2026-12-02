from http import HTTPStatus
from typing import Any
from urllib.parse import quote

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.error import Error
from ...models.graph_constraint_write_error import GraphConstraintWriteError
from ...models.transaction_commit_request import TransactionCommitRequest
from ...models.transaction_session_commit_response import TransactionSessionCommitResponse
from ...models.transaction_write_error import TransactionWriteError
from ...types import UNSET, Response, Unset


def _get_kwargs(
    transaction_id: str,
    *,
    body: TransactionCommitRequest | Unset = UNSET,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/db/v1/transactions/{transaction_id}/commit".format(
            transaction_id=quote(str(transaction_id), safe=""),
        ),
    }

    if not isinstance(body, Unset):
        _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str | None:
    if response.status_code == 200:
        response_200 = TransactionSessionCommitResponse.from_dict(response.json())

        return response_200

    if response.status_code == 202:
        response_202 = TransactionSessionCommitResponse.from_dict(response.json())

        return response_202

    if response.status_code == 400:
        response_400 = Error.from_dict(response.json())

        return response_400

    if response.status_code == 403:
        if response.headers.get("content-type", "").partition(";")[0].strip().lower() == "text/plain":
            return response.text

        def _parse_response_403(data: object) -> Error | TransactionWriteError:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                response_403_type_0 = TransactionWriteError.from_dict(data)

                return response_403_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            response_403_type_1 = Error.from_dict(data)

            return response_403_type_1

        response_403 = _parse_response_403(response.json())

        return response_403

    if response.status_code == 404:
        response_404 = Error.from_dict(response.json())

        return response_404

    if response.status_code == 409:
        if response.headers.get("content-type", "").partition(";")[0].strip().lower() == "text/plain":
            return response.text
        response_409 = TransactionSessionCommitResponse.from_dict(response.json())

        return response_409

    if response.status_code == 500:
        response_500 = Error.from_dict(response.json())

        return response_500

    if response.status_code == 503:
        if response.headers.get("content-type", "").partition(";")[0].strip().lower() == "text/plain":
            return response.text

        def _parse_response_503(data: object) -> Error | GraphConstraintWriteError | TransactionWriteError:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                response_503_type_0 = GraphConstraintWriteError.from_dict(data)

                return response_503_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                response_503_type_1 = TransactionWriteError.from_dict(data)

                return response_503_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            response_503_type_2 = Error.from_dict(data)

            return response_503_type_2

        response_503 = _parse_response_503(response.json())

        return response_503

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    transaction_id: str,
    *,
    client: AuthenticatedClient,
    body: TransactionCommitRequest | Unset = UNSET,
) -> Response[Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str]:
    """Commit a transaction session

    Args:
        transaction_id (str):
        body (TransactionCommitRequest | Unset): Stateless OCC (Optimistic Concurrency Control)
            transaction commit request.

            The client reads documents (capturing version tokens from the X-Antfly-Version
            response header on lookups), computes writes locally, then submits everything
            in this single commit request. The server validates that all read versions
            still match before executing writes atomically via 2PC.

            **No server-side state**: There is no "begin" endpoint. The client manages
            its own read set and submits the full transaction in one request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str]
    """

    kwargs = _get_kwargs(
        transaction_id=transaction_id,
        body=body,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    transaction_id: str,
    *,
    client: AuthenticatedClient,
    body: TransactionCommitRequest | Unset = UNSET,
) -> Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str | None:
    """Commit a transaction session

    Args:
        transaction_id (str):
        body (TransactionCommitRequest | Unset): Stateless OCC (Optimistic Concurrency Control)
            transaction commit request.

            The client reads documents (capturing version tokens from the X-Antfly-Version
            response header on lookups), computes writes locally, then submits everything
            in this single commit request. The server validates that all read versions
            still match before executing writes atomically via 2PC.

            **No server-side state**: There is no "begin" endpoint. The client manages
            its own read set and submits the full transaction in one request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str
    """

    return sync_detailed(
        transaction_id=transaction_id,
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    transaction_id: str,
    *,
    client: AuthenticatedClient,
    body: TransactionCommitRequest | Unset = UNSET,
) -> Response[Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str]:
    """Commit a transaction session

    Args:
        transaction_id (str):
        body (TransactionCommitRequest | Unset): Stateless OCC (Optimistic Concurrency Control)
            transaction commit request.

            The client reads documents (capturing version tokens from the X-Antfly-Version
            response header on lookups), computes writes locally, then submits everything
            in this single commit request. The server validates that all read versions
            still match before executing writes atomically via 2PC.

            **No server-side state**: There is no "begin" endpoint. The client manages
            its own read set and submits the full transaction in one request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str]
    """

    kwargs = _get_kwargs(
        transaction_id=transaction_id,
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    transaction_id: str,
    *,
    client: AuthenticatedClient,
    body: TransactionCommitRequest | Unset = UNSET,
) -> Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str | None:
    """Commit a transaction session

    Args:
        transaction_id (str):
        body (TransactionCommitRequest | Unset): Stateless OCC (Optimistic Concurrency Control)
            transaction commit request.

            The client reads documents (capturing version tokens from the X-Antfly-Version
            response header on lookups), computes writes locally, then submits everything
            in this single commit request. The server validates that all read versions
            still match before executing writes atomically via 2PC.

            **No server-side state**: There is no "begin" endpoint. The client manages
            its own read set and submits the full transaction in one request.

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Error | GraphConstraintWriteError | TransactionWriteError | TransactionSessionCommitResponse | str
    """

    return (
        await asyncio_detailed(
            transaction_id=transaction_id,
            client=client,
            body=body,
        )
    ).parsed
