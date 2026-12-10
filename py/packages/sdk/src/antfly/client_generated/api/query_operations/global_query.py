from http import HTTPStatus
from typing import Any

import httpx

from ... import errors
from ...client import AuthenticatedClient, Client
from ...models.document_artifact_publication_failed_error import DocumentArtifactPublicationFailedError
from ...models.error import Error
from ...models.exact_sort_error import ExactSortError
from ...models.global_stateful_query_request import GlobalStatefulQueryRequest
from ...models.graph_anchor_filter_requires_index_error import GraphAnchorFilterRequiresIndexError
from ...models.graph_distinct_budget_exceeded_error import GraphDistinctBudgetExceededError
from ...models.graph_match_operation_limit_exceeded_error import GraphMatchOperationLimitExceededError
from ...models.graph_path_weight_domain_error import GraphPathWeightDomainError
from ...models.graph_query_unsupported_error import GraphQueryUnsupportedError
from ...models.graph_work_budget_exceeded_error import GraphWorkBudgetExceededError
from ...models.hierarchy_cursor_stale_error import HierarchyCursorStaleError
from ...models.query_candidate_budget_exceeded_error import QueryCandidateBudgetExceededError
from ...models.query_dependency_error import QueryDependencyError
from ...models.query_filter_error import QueryFilterError
from ...models.query_responses import QueryResponses
from ...models.query_temporarily_unavailable_error import QueryTemporarilyUnavailableError
from ...models.reranker_candidate_limit_exceeded_error import RerankerCandidateLimitExceededError
from ...models.retained_query_snapshot_unavailable_error import RetainedQuerySnapshotUnavailableError
from ...models.table_storage_unreadable_error import TableStorageUnreadableError
from ...models.topology_changed_error import TopologyChangedError
from ...models.unsupported_hierarchy_grouping_error import UnsupportedHierarchyGroupingError
from ...models.unsupported_query_error import UnsupportedQueryError
from ...types import File, Response


def _get_kwargs(
    *,
    body: GlobalStatefulQueryRequest | File,
) -> dict[str, Any]:
    headers: dict[str, Any] = {}

    _kwargs: dict[str, Any] = {
        "method": "post",
        "url": "/db/v1/query",
    }

    if isinstance(body, GlobalStatefulQueryRequest):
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
    DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | QueryDependencyError
    | Error
    | TableStorageUnreadableError
    | ExactSortError
    | GraphAnchorFilterRequiresIndexError
    | GraphDistinctBudgetExceededError
    | GraphMatchOperationLimitExceededError
    | GraphPathWeightDomainError
    | GraphQueryUnsupportedError
    | GraphWorkBudgetExceededError
    | QueryCandidateBudgetExceededError
    | QueryDependencyError
    | QueryFilterError
    | RerankerCandidateLimitExceededError
    | UnsupportedHierarchyGroupingError
    | UnsupportedQueryError
    | QueryDependencyError
    | QueryResponses
    | QueryTemporarilyUnavailableError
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

    if response.status_code == 413:
        response_413 = QueryDependencyError.from_dict(response.json())

        return response_413

    if response.status_code == 422:

        def _parse_response_422(
            data: object,
        ) -> (
            ExactSortError
            | GraphAnchorFilterRequiresIndexError
            | GraphDistinctBudgetExceededError
            | GraphMatchOperationLimitExceededError
            | GraphPathWeightDomainError
            | GraphQueryUnsupportedError
            | GraphWorkBudgetExceededError
            | QueryCandidateBudgetExceededError
            | QueryDependencyError
            | QueryFilterError
            | RerankerCandidateLimitExceededError
            | UnsupportedHierarchyGroupingError
            | UnsupportedQueryError
        ):
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_unprocessable_error_type_0 = ExactSortError.from_dict(data)

                return componentsschemas_query_unprocessable_error_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_unprocessable_error_type_1 = QueryCandidateBudgetExceededError.from_dict(data)

                return componentsschemas_query_unprocessable_error_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_unprocessable_error_type_2 = RerankerCandidateLimitExceededError.from_dict(data)

                return componentsschemas_query_unprocessable_error_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_graph_query_unprocessable_error_type_0 = GraphDistinctBudgetExceededError.from_dict(
                    data
                )

                return componentsschemas_graph_query_unprocessable_error_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_graph_query_unprocessable_error_type_1 = GraphWorkBudgetExceededError.from_dict(data)

                return componentsschemas_graph_query_unprocessable_error_type_1
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_graph_query_unprocessable_error_type_2 = GraphPathWeightDomainError.from_dict(data)

                return componentsschemas_graph_query_unprocessable_error_type_2
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_graph_query_unprocessable_error_type_3 = (
                    GraphAnchorFilterRequiresIndexError.from_dict(data)
                )

                return componentsschemas_graph_query_unprocessable_error_type_3
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_graph_query_unprocessable_error_type_4 = GraphQueryUnsupportedError.from_dict(data)

                return componentsschemas_graph_query_unprocessable_error_type_4
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_graph_query_unprocessable_error_type_5 = (
                    GraphMatchOperationLimitExceededError.from_dict(data)
                )

                return componentsschemas_graph_query_unprocessable_error_type_5
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_unprocessable_error_type_4 = QueryFilterError.from_dict(data)

                return componentsschemas_query_unprocessable_error_type_4
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_unprocessable_error_type_5 = UnsupportedHierarchyGroupingError.from_dict(data)

                return componentsschemas_query_unprocessable_error_type_5
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                componentsschemas_query_unprocessable_error_type_6 = UnsupportedQueryError.from_dict(data)

                return componentsschemas_query_unprocessable_error_type_6
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            componentsschemas_query_unprocessable_error_type_7 = QueryDependencyError.from_dict(data)

            return componentsschemas_query_unprocessable_error_type_7

        response_422 = _parse_response_422(response.json())

        return response_422

    if response.status_code == 429:
        response_429 = QueryDependencyError.from_dict(response.json())

        return response_429

    if response.status_code == 500:

        def _parse_response_500(data: object) -> Error | TableStorageUnreadableError:
            try:
                if not isinstance(data, dict):
                    raise TypeError()
                response_500_type_0 = Error.from_dict(data)

                return response_500_type_0
            except (TypeError, ValueError, AttributeError, KeyError):
                pass
            if not isinstance(data, dict):
                raise TypeError()
            response_500_type_1 = TableStorageUnreadableError.from_dict(data)

            return response_500_type_1

        response_500 = _parse_response_500(response.json())

        return response_500

    if response.status_code == 502:
        response_502 = QueryDependencyError.from_dict(response.json())

        return response_502

    if response.status_code == 503:
        response_503 = QueryTemporarilyUnavailableError.from_dict(response.json())

        return response_503

    if response.status_code == 504:
        response_504 = QueryDependencyError.from_dict(response.json())

        return response_504

    if client.raise_on_unexpected_status:
        raise errors.UnexpectedStatus(response.status_code, response.content)
    else:
        return None


def _build_response(
    *, client: AuthenticatedClient | Client, response: httpx.Response
) -> Response[
    DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | QueryDependencyError
    | Error
    | TableStorageUnreadableError
    | ExactSortError
    | GraphAnchorFilterRequiresIndexError
    | GraphDistinctBudgetExceededError
    | GraphMatchOperationLimitExceededError
    | GraphPathWeightDomainError
    | GraphQueryUnsupportedError
    | GraphWorkBudgetExceededError
    | QueryCandidateBudgetExceededError
    | QueryDependencyError
    | QueryFilterError
    | RerankerCandidateLimitExceededError
    | UnsupportedHierarchyGroupingError
    | UnsupportedQueryError
    | QueryDependencyError
    | QueryResponses
    | QueryTemporarilyUnavailableError
]:
    return Response(
        status_code=HTTPStatus(response.status_code),
        content=response.content,
        headers=response.headers,
        parsed=_parse_response(client=client, response=response),
    )


def sync_detailed(
    *,
    client: AuthenticatedClient,
    body: GlobalStatefulQueryRequest | File,
) -> Response[
    DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | QueryDependencyError
    | Error
    | TableStorageUnreadableError
    | ExactSortError
    | GraphAnchorFilterRequiresIndexError
    | GraphDistinctBudgetExceededError
    | GraphMatchOperationLimitExceededError
    | GraphPathWeightDomainError
    | GraphQueryUnsupportedError
    | GraphWorkBudgetExceededError
    | QueryCandidateBudgetExceededError
    | QueryDependencyError
    | QueryFilterError
    | RerankerCandidateLimitExceededError
    | UnsupportedHierarchyGroupingError
    | UnsupportedQueryError
    | QueryDependencyError
    | QueryResponses
    | QueryTemporarilyUnavailableError
]:
    r"""Perform a global query

     Executes a query across all relevant tables and shards based on the query content.

    ## Query Examples

    **Text search** across every text field:
    ```json
    {
      \"table\": \"wikipedia\",
      \"text\": \"computer\",
      \"limit\": 10
    }
    ```

    **Text search in one field:**
    ```json
    {
      \"table\": \"wikipedia\",
      \"retrievers\": {\"body\": {\"text\": {\"query\": {\"match\": {\"field\": \"body\", \"text\":
    \"computer\"}}}}},
      \"limit\": 10
    }
    ```

    **Semantic search:**
    ```json
    {
      \"table\": \"articles\",
      \"retrievers\": {
        \"meaning\": {\"semantic\": {\"index\": \"title_body_embedding\", \"text\": \"artificial
    intelligence
    applications\"}}
      },
      \"limit\": 20
    }
    ```

    **Hybrid search (RRF):**
    ```json
    {
      \"table\": \"products\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"range\": {\"price\": {\"lt\": 2000}}},
            {\"term\": {\"field\": \"in_stock\", \"value\": true}}
          ]
        }
      },
      \"retrievers\": {
        \"keywords\": {\"text\": {\"query\": {\"match\": {\"field\": \"name\", \"text\": \"laptop
    gaming\"}}}},
        \"meaning\": {\"semantic\": {\"index\": \"product_embedding\", \"text\": \"high performance
    gaming computers\"}}
      },
      \"fields\": [\"name\", \"price\", \"description\"],
      \"limit\": 15
    }
    ```

    **With filtering:**
    ```json
    {
      \"table\": \"users\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"prefix\": {\"field\": \"_id\", \"value\": \"tenant:acme:\"}},
            {\"term\": {\"field\": \"active\", \"value\": true}}
          ],
          \"must_not\": [{\"term\": {\"field\": \"status\", \"value\": \"deleted\"}}]
        }
      },
      \"limit\": 50
    }
    ```

    **NDJSON format:**
    For bulk queries, send multiple queries as NDJSON with `Content-Type: application/x-ndjson`.
    Each line must end with `\n`:
    ```
    {\"table\":\"wiki\",\"retrievers\":{\"meaning\":{\"semantic\":{\"index\":\"emb\",\"text\":\"AI\"}}},
    \"limit\":5}
    {\"table\":\"docs\",\"text\":\"tutorial\",\"limit\":10}
    ```

    Args:
        body (GlobalStatefulQueryRequest): A stateful global query. Specify a table target or a
            composed source.
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | QueryDependencyError | Error | TableStorageUnreadableError | ExactSortError | GraphAnchorFilterRequiresIndexError | GraphDistinctBudgetExceededError | GraphMatchOperationLimitExceededError | GraphPathWeightDomainError | GraphQueryUnsupportedError | GraphWorkBudgetExceededError | QueryCandidateBudgetExceededError | QueryDependencyError | QueryFilterError | RerankerCandidateLimitExceededError | UnsupportedHierarchyGroupingError | UnsupportedQueryError | QueryDependencyError | QueryResponses | QueryTemporarilyUnavailableError]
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
    client: AuthenticatedClient,
    body: GlobalStatefulQueryRequest | File,
) -> (
    DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | QueryDependencyError
    | Error
    | TableStorageUnreadableError
    | ExactSortError
    | GraphAnchorFilterRequiresIndexError
    | GraphDistinctBudgetExceededError
    | GraphMatchOperationLimitExceededError
    | GraphPathWeightDomainError
    | GraphQueryUnsupportedError
    | GraphWorkBudgetExceededError
    | QueryCandidateBudgetExceededError
    | QueryDependencyError
    | QueryFilterError
    | RerankerCandidateLimitExceededError
    | UnsupportedHierarchyGroupingError
    | UnsupportedQueryError
    | QueryDependencyError
    | QueryResponses
    | QueryTemporarilyUnavailableError
    | None
):
    r"""Perform a global query

     Executes a query across all relevant tables and shards based on the query content.

    ## Query Examples

    **Text search** across every text field:
    ```json
    {
      \"table\": \"wikipedia\",
      \"text\": \"computer\",
      \"limit\": 10
    }
    ```

    **Text search in one field:**
    ```json
    {
      \"table\": \"wikipedia\",
      \"retrievers\": {\"body\": {\"text\": {\"query\": {\"match\": {\"field\": \"body\", \"text\":
    \"computer\"}}}}},
      \"limit\": 10
    }
    ```

    **Semantic search:**
    ```json
    {
      \"table\": \"articles\",
      \"retrievers\": {
        \"meaning\": {\"semantic\": {\"index\": \"title_body_embedding\", \"text\": \"artificial
    intelligence
    applications\"}}
      },
      \"limit\": 20
    }
    ```

    **Hybrid search (RRF):**
    ```json
    {
      \"table\": \"products\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"range\": {\"price\": {\"lt\": 2000}}},
            {\"term\": {\"field\": \"in_stock\", \"value\": true}}
          ]
        }
      },
      \"retrievers\": {
        \"keywords\": {\"text\": {\"query\": {\"match\": {\"field\": \"name\", \"text\": \"laptop
    gaming\"}}}},
        \"meaning\": {\"semantic\": {\"index\": \"product_embedding\", \"text\": \"high performance
    gaming computers\"}}
      },
      \"fields\": [\"name\", \"price\", \"description\"],
      \"limit\": 15
    }
    ```

    **With filtering:**
    ```json
    {
      \"table\": \"users\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"prefix\": {\"field\": \"_id\", \"value\": \"tenant:acme:\"}},
            {\"term\": {\"field\": \"active\", \"value\": true}}
          ],
          \"must_not\": [{\"term\": {\"field\": \"status\", \"value\": \"deleted\"}}]
        }
      },
      \"limit\": 50
    }
    ```

    **NDJSON format:**
    For bulk queries, send multiple queries as NDJSON with `Content-Type: application/x-ndjson`.
    Each line must end with `\n`:
    ```
    {\"table\":\"wiki\",\"retrievers\":{\"meaning\":{\"semantic\":{\"index\":\"emb\",\"text\":\"AI\"}}},
    \"limit\":5}
    {\"table\":\"docs\",\"text\":\"tutorial\",\"limit\":10}
    ```

    Args:
        body (GlobalStatefulQueryRequest): A stateful global query. Specify a table target or a
            composed source.
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | QueryDependencyError | Error | TableStorageUnreadableError | ExactSortError | GraphAnchorFilterRequiresIndexError | GraphDistinctBudgetExceededError | GraphMatchOperationLimitExceededError | GraphPathWeightDomainError | GraphQueryUnsupportedError | GraphWorkBudgetExceededError | QueryCandidateBudgetExceededError | QueryDependencyError | QueryFilterError | RerankerCandidateLimitExceededError | UnsupportedHierarchyGroupingError | UnsupportedQueryError | QueryDependencyError | QueryResponses | QueryTemporarilyUnavailableError
    """

    return sync_detailed(
        client=client,
        body=body,
    ).parsed


async def asyncio_detailed(
    *,
    client: AuthenticatedClient,
    body: GlobalStatefulQueryRequest | File,
) -> Response[
    DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | QueryDependencyError
    | Error
    | TableStorageUnreadableError
    | ExactSortError
    | GraphAnchorFilterRequiresIndexError
    | GraphDistinctBudgetExceededError
    | GraphMatchOperationLimitExceededError
    | GraphPathWeightDomainError
    | GraphQueryUnsupportedError
    | GraphWorkBudgetExceededError
    | QueryCandidateBudgetExceededError
    | QueryDependencyError
    | QueryFilterError
    | RerankerCandidateLimitExceededError
    | UnsupportedHierarchyGroupingError
    | UnsupportedQueryError
    | QueryDependencyError
    | QueryResponses
    | QueryTemporarilyUnavailableError
]:
    r"""Perform a global query

     Executes a query across all relevant tables and shards based on the query content.

    ## Query Examples

    **Text search** across every text field:
    ```json
    {
      \"table\": \"wikipedia\",
      \"text\": \"computer\",
      \"limit\": 10
    }
    ```

    **Text search in one field:**
    ```json
    {
      \"table\": \"wikipedia\",
      \"retrievers\": {\"body\": {\"text\": {\"query\": {\"match\": {\"field\": \"body\", \"text\":
    \"computer\"}}}}},
      \"limit\": 10
    }
    ```

    **Semantic search:**
    ```json
    {
      \"table\": \"articles\",
      \"retrievers\": {
        \"meaning\": {\"semantic\": {\"index\": \"title_body_embedding\", \"text\": \"artificial
    intelligence
    applications\"}}
      },
      \"limit\": 20
    }
    ```

    **Hybrid search (RRF):**
    ```json
    {
      \"table\": \"products\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"range\": {\"price\": {\"lt\": 2000}}},
            {\"term\": {\"field\": \"in_stock\", \"value\": true}}
          ]
        }
      },
      \"retrievers\": {
        \"keywords\": {\"text\": {\"query\": {\"match\": {\"field\": \"name\", \"text\": \"laptop
    gaming\"}}}},
        \"meaning\": {\"semantic\": {\"index\": \"product_embedding\", \"text\": \"high performance
    gaming computers\"}}
      },
      \"fields\": [\"name\", \"price\", \"description\"],
      \"limit\": 15
    }
    ```

    **With filtering:**
    ```json
    {
      \"table\": \"users\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"prefix\": {\"field\": \"_id\", \"value\": \"tenant:acme:\"}},
            {\"term\": {\"field\": \"active\", \"value\": true}}
          ],
          \"must_not\": [{\"term\": {\"field\": \"status\", \"value\": \"deleted\"}}]
        }
      },
      \"limit\": 50
    }
    ```

    **NDJSON format:**
    For bulk queries, send multiple queries as NDJSON with `Content-Type: application/x-ndjson`.
    Each line must end with `\n`:
    ```
    {\"table\":\"wiki\",\"retrievers\":{\"meaning\":{\"semantic\":{\"index\":\"emb\",\"text\":\"AI\"}}},
    \"limit\":5}
    {\"table\":\"docs\",\"text\":\"tutorial\",\"limit\":10}
    ```

    Args:
        body (GlobalStatefulQueryRequest): A stateful global query. Specify a table target or a
            composed source.
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        Response[DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | QueryDependencyError | Error | TableStorageUnreadableError | ExactSortError | GraphAnchorFilterRequiresIndexError | GraphDistinctBudgetExceededError | GraphMatchOperationLimitExceededError | GraphPathWeightDomainError | GraphQueryUnsupportedError | GraphWorkBudgetExceededError | QueryCandidateBudgetExceededError | QueryDependencyError | QueryFilterError | RerankerCandidateLimitExceededError | UnsupportedHierarchyGroupingError | UnsupportedQueryError | QueryDependencyError | QueryResponses | QueryTemporarilyUnavailableError]
    """

    kwargs = _get_kwargs(
        body=body,
    )

    response = await client.get_async_httpx_client().request(**kwargs)

    return _build_response(client=client, response=response)


async def asyncio(
    *,
    client: AuthenticatedClient,
    body: GlobalStatefulQueryRequest | File,
) -> (
    DocumentArtifactPublicationFailedError
    | HierarchyCursorStaleError
    | RetainedQuerySnapshotUnavailableError
    | TopologyChangedError
    | Error
    | QueryDependencyError
    | Error
    | TableStorageUnreadableError
    | ExactSortError
    | GraphAnchorFilterRequiresIndexError
    | GraphDistinctBudgetExceededError
    | GraphMatchOperationLimitExceededError
    | GraphPathWeightDomainError
    | GraphQueryUnsupportedError
    | GraphWorkBudgetExceededError
    | QueryCandidateBudgetExceededError
    | QueryDependencyError
    | QueryFilterError
    | RerankerCandidateLimitExceededError
    | UnsupportedHierarchyGroupingError
    | UnsupportedQueryError
    | QueryDependencyError
    | QueryResponses
    | QueryTemporarilyUnavailableError
    | None
):
    r"""Perform a global query

     Executes a query across all relevant tables and shards based on the query content.

    ## Query Examples

    **Text search** across every text field:
    ```json
    {
      \"table\": \"wikipedia\",
      \"text\": \"computer\",
      \"limit\": 10
    }
    ```

    **Text search in one field:**
    ```json
    {
      \"table\": \"wikipedia\",
      \"retrievers\": {\"body\": {\"text\": {\"query\": {\"match\": {\"field\": \"body\", \"text\":
    \"computer\"}}}}},
      \"limit\": 10
    }
    ```

    **Semantic search:**
    ```json
    {
      \"table\": \"articles\",
      \"retrievers\": {
        \"meaning\": {\"semantic\": {\"index\": \"title_body_embedding\", \"text\": \"artificial
    intelligence
    applications\"}}
      },
      \"limit\": 20
    }
    ```

    **Hybrid search (RRF):**
    ```json
    {
      \"table\": \"products\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"range\": {\"price\": {\"lt\": 2000}}},
            {\"term\": {\"field\": \"in_stock\", \"value\": true}}
          ]
        }
      },
      \"retrievers\": {
        \"keywords\": {\"text\": {\"query\": {\"match\": {\"field\": \"name\", \"text\": \"laptop
    gaming\"}}}},
        \"meaning\": {\"semantic\": {\"index\": \"product_embedding\", \"text\": \"high performance
    gaming computers\"}}
      },
      \"fields\": [\"name\", \"price\", \"description\"],
      \"limit\": 15
    }
    ```

    **With filtering:**
    ```json
    {
      \"table\": \"users\",
      \"query\": {
        \"bool\": {
          \"filter\": [
            {\"prefix\": {\"field\": \"_id\", \"value\": \"tenant:acme:\"}},
            {\"term\": {\"field\": \"active\", \"value\": true}}
          ],
          \"must_not\": [{\"term\": {\"field\": \"status\", \"value\": \"deleted\"}}]
        }
      },
      \"limit\": 50
    }
    ```

    **NDJSON format:**
    For bulk queries, send multiple queries as NDJSON with `Content-Type: application/x-ndjson`.
    Each line must end with `\n`:
    ```
    {\"table\":\"wiki\",\"retrievers\":{\"meaning\":{\"semantic\":{\"index\":\"emb\",\"text\":\"AI\"}}},
    \"limit\":5}
    {\"table\":\"docs\",\"text\":\"tutorial\",\"limit\":10}
    ```

    Args:
        body (GlobalStatefulQueryRequest): A stateful global query. Specify a table target or a
            composed source.
        body (File):

    Raises:
        errors.UnexpectedStatus: If the server returns an undocumented status code and Client.raise_on_unexpected_status is True.
        httpx.TimeoutException: If the request takes longer than Client.timeout.

    Returns:
        DocumentArtifactPublicationFailedError | HierarchyCursorStaleError | RetainedQuerySnapshotUnavailableError | TopologyChangedError | Error | QueryDependencyError | Error | TableStorageUnreadableError | ExactSortError | GraphAnchorFilterRequiresIndexError | GraphDistinctBudgetExceededError | GraphMatchOperationLimitExceededError | GraphPathWeightDomainError | GraphQueryUnsupportedError | GraphWorkBudgetExceededError | QueryCandidateBudgetExceededError | QueryDependencyError | QueryFilterError | RerankerCandidateLimitExceededError | UnsupportedHierarchyGroupingError | UnsupportedQueryError | QueryDependencyError | QueryResponses | QueryTemporarilyUnavailableError
    """

    return (
        await asyncio_detailed(
            client=client,
            body=body,
        )
    ).parsed
