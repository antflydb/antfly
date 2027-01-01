from http import HTTPStatus
from typing import Any, cast
from urllib.parse import quote

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.error import Error
from ...models.graph_rule_preview import GraphRulePreview
from ...models.graph_rule_preview_request import GraphRulePreviewRequest
from ...types import Response


def _get_kwargs(
    graph_name: str,
    *,
    body: GraphRulePreviewRequest,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/db/v1/graphs/{graph_name}/rules/preview".format(
            graph_name=quote(str(graph_name), safe=""),
        ),
    }

    _kwargs["json"] = body.to_dict()

    headers["Content-Type"] = "application/json"

    _kwargs["headers"] = headers
    return _kwargs


def _parse_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Any | Error | GraphRulePreview | None:
    if response.status_code == 200:
        response_200 = GraphRulePreview.from_dict(response.json())

        return response_200

    if response.status_code == 400:
        response_400 = Error.from_dict(response.json())

        return response_400

    if response.status_code == 401:
        response_401 = cast(Any, None)
        return response_401

    if response.status_code == 403:
        response_403 = cast(Any, None)
        return response_403

    if response.status_code == 404:
        response_404 = Error.from_dict(response.json())

        return response_404

    if response.status_code == 409:
        response_409 = cast(Any, None)
        return response_409

    if response.status_code == 429:
        response_429 = cast(Any, None)
        return response_429

    if response.status_code == 503:
        response_503 = cast(Any, None)
        return response_503

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[Any | Error | GraphRulePreview]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    graph_name: str,
    *,
    client: AuthenticatedClient,
    body: GraphRulePreviewRequest,
) -> Response[Any | Error | GraphRulePreview]:
    """Preview rules over a named graph

     Checks a rule program against the graph and runs one of its predicates without storing anything.
    Rules are Datalog with stratified negation. A binary predicate names a relationship type and a unary
    one names a label; a constant names the node whose key property equals it. A name that is not a
    lowercase word is written in single quotes, as in `'LEADS'(P, T)`.

    The program is rejected with `400` and a source span when it has a syntax error, uses an unknown
    predicate, is unsafe, or is not stratifiable. An admitted predicate that can be rewritten into one
    graph statement is executed under the caller's graph, table and row permissions and its facts are
    returned. A predicate that needs recursion beyond a `transitive` property is reported as
    `fixpoint_required` and is not executed.

    Experimental. Requires graph admin permission, as rule authoring will.

    Args:
        graph_name (str):
        body (GraphRulePreviewRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | Error | GraphRulePreview]
    """

    kwargs = _get_kwargs(
        graph_name=graph_name,
        body=body,
    )

    response = client.get_httpx_client().request(
        **kwargs,
    )

    return _build_response(client=client, response=response)


def sync(
    graph_name: str,
    *,
    client: AuthenticatedClient,
    body: GraphRulePreviewRequest,
) -> Any | Error | GraphRulePreview | None:
    """Preview rules over a named graph

     Checks a rule program against the graph and runs one of its predicates without storing anything.
    Rules are Datalog with stratified negation. A binary predicate names a relationship type and a unary
    one names a label; a constant names the node whose key property equals it. A name that is not a
    lowercase word is written in single quotes, as in `'LEADS'(P, T)`.

    The program is rejected with `400` and a source span when it has a syntax error, uses an unknown
    predicate, is unsafe, or is not stratifiable. An admitted predicate that can be rewritten into one
    graph statement is executed under the caller's graph, table and row permissions and its facts are
    returned. A predicate that needs recursion beyond a `transitive` property is reported as
    `fixpoint_required` and is not executed.

    Experimental. Requires graph admin permission, as rule authoring will.

    Args:
        graph_name (str):
        body (GraphRulePreviewRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | Error | GraphRulePreview
    """

    return sync_detailed(
        graph_name=graph_name,
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    graph_name: str,
    *,
    client: AuthenticatedClient,
    body: GraphRulePreviewRequest,
) -> Response[Any | Error | GraphRulePreview]:
    """Preview rules over a named graph

     Checks a rule program against the graph and runs one of its predicates without storing anything.
    Rules are Datalog with stratified negation. A binary predicate names a relationship type and a unary
    one names a label; a constant names the node whose key property equals it. A name that is not a
    lowercase word is written in single quotes, as in `'LEADS'(P, T)`.

    The program is rejected with `400` and a source span when it has a syntax error, uses an unknown
    predicate, is unsafe, or is not stratifiable. An admitted predicate that can be rewritten into one
    graph statement is executed under the caller's graph, table and row permissions and its facts are
    returned. A predicate that needs recursion beyond a `transitive` property is reported as
    `fixpoint_required` and is not executed.

    Experimental. Requires graph admin permission, as rule authoring will.

    Args:
        graph_name (str):
        body (GraphRulePreviewRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[Any | Error | GraphRulePreview]
    """

    kwargs = _get_kwargs(
        graph_name=graph_name,
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    graph_name: str,
    *,
    client: AuthenticatedClient,
    body: GraphRulePreviewRequest,
) -> Any | Error | GraphRulePreview | None:
    """Preview rules over a named graph

     Checks a rule program against the graph and runs one of its predicates without storing anything.
    Rules are Datalog with stratified negation. A binary predicate names a relationship type and a unary
    one names a label; a constant names the node whose key property equals it. A name that is not a
    lowercase word is written in single quotes, as in `'LEADS'(P, T)`.

    The program is rejected with `400` and a source span when it has a syntax error, uses an unknown
    predicate, is unsafe, or is not stratifiable. An admitted predicate that can be rewritten into one
    graph statement is executed under the caller's graph, table and row permissions and its facts are
    returned. A predicate that needs recursion beyond a `transitive` property is reported as
    `fixpoint_required` and is not executed.

    Experimental. Requires graph admin permission, as rule authoring will.

    Args:
        graph_name (str):
        body (GraphRulePreviewRequest):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Any | Error | GraphRulePreview
    """

    return (
        await asyncio_detailed(
            graph_name=graph_name,
            client=client,
            body=body,
        )
    ).parsed
