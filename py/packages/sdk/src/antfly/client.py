"""Main client interface for Antfly SDK."""

import base64
import hashlib
import json
import math
import re
import threading
import time
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from copy import copy
from pathlib import Path
from typing import Any, TypeAlias
from urllib.parse import quote

from httpx import Response, Timeout

from antfly.client_generated import Client
from antfly.client_generated.client import AuthenticatedClient
from antfly.client_generated.models import (
    AntflyEmbedderConfig,
    AntflyEmbedderConfigProvider,
    BackupRequest,
    BackupTableResponse201,
    BatchRequest,
    BatchRequestInserts,
    BatchResponse,
    BedrockEmbedderConfig,
    ChunkEmbeddingContext,
    ChunkEmbeddingObject,
    ChunkEmbeddingResponse,
    ClusterBackupRequest,
    ClusterBackupResponse,
    ClusterRestoreRequest,
    CommitRequires,
    CreateAlgebraicIndexRequest,
    CreatedAlgebraicIndex,
    CreatedEmbeddingsIndex,
    CreatedFullTextIndex,
    CreatedGraphIndex,
    CreatedRelationalIndex,
    CreateEmbeddingsIndexRequest,
    CreateFullTextIndexRequest,
    CreateGraphIndexRequest,
    CreateRelationalIndexRequest,
    ExtractionRequest,
    ExtractionResponse,
    GeneratedDecideRequest,
    GeneratedExtractionRequest,
    GraphKShortestPathsQuery,
    GraphMatchQuery,
    GraphQueries,
    GraphShortestPathQuery,
    GraphTraverseQuery,
    IndexMaintenanceRequest,
    IndexMaintenanceResponse,
    IndexPublicationState,
    IndexPublicationStatus,
    IndexPublicationStatusIndexType,
    InferenceContextPrepareRequest,
    InferenceContextPrepareResponse,
    InferenceDecideRequest,
    InferenceDecideResponse,
    InferenceGenerateChunk,
    InferenceGenerateRequest,
    InferenceGenerateResponse,
    InferenceReadRequest,
    InferenceReadResponse,
    OllamaEmbedderConfig,
    OpenAIEmbedderConfig,
    QueryResponses,
    RestoreJob,
    RestoreJobPhase,
    RestoreJobScope,
    RestoreRequest,
    SchemaValidationState,
    SchemaValidationStatus,
    SQLCatalogOperationReceipt,
    SQLDiagnostic,
    SQLNotificationPage,
    SQLNotificationPollRequest,
    SQLPreparedExecutionRequest,
    SQLPreparedResponse,
    SQLPrepareRequest,
    SQLRequest,
    SQLResponse,
    SyncLevel,
    Transform,
)
from antfly.client_generated.models import (
    EmbedderConfig as EmbedderConfig,
)
from antfly.client_generated.models import (
    EmbedderProvider as EmbedderProvider,
)
from antfly.client_generated.types import UNSET, Unset

from ._admission import Admission
from ._artifact_model import ARTIFACT_MODEL_MAX_RESPONSE_BYTES, artifact_model_reply
from .exceptions import (
    AntflyException,
    AntflyHTTPError,
    AntflyNotFoundError,
    AntflyResponseError,
    BackupError,
    ClientCapacityError,
    IndexMutationTemporarilyUnavailableError,
    InferenceAPIError,
    InferenceCapacityError,
    StorageResourceExhaustedError,
)
from .graph_queries import require_graph_identifier as _require_graph_identifier
from .graph_results import decode_query_responses
from .index_config import validate_create_index_request_relationships
from .native_kv import NativeKvCheckpoint

DEFAULT_WRITE_MAX_REQUEST_BYTES = 64 << 20
DEFAULT_MAX_JSON_RESPONSE_BYTES = 64 << 20
DEFAULT_MAX_ERROR_RESPONSE_BYTES = 1 << 20
INDEX_MUTATION_TEMPORARILY_UNAVAILABLE_CODES = frozenset(
    {"index_capability_upgrade_pending", "index_probe_unavailable"}
)
MAX_INFERENCE_ERROR_BYTES = 1 << 20
MAX_GENERATION_RESPONSE_BYTES = 16 << 20
MAX_EXTRACTION_RESPONSE_BYTES = 16 << 20
MAX_GENERATION_SSE_EVENT_BYTES = 16 << 20
MAX_GENERATION_SSE_LINE_BYTES = 16 << 20
MAX_GRAPH_EDGE_TYPES = 64
MAX_GRAPH_EDGE_TYPE_UTF8_BYTES = 64 << 10
MAX_GRAPH_MATCH_QUERIES = 8

CreateIndexRequest: TypeAlias = (
    CreateFullTextIndexRequest
    | CreateEmbeddingsIndexRequest
    | CreateGraphIndexRequest
    | CreateAlgebraicIndexRequest
    | CreateRelationalIndexRequest
)
IndexEmbedderConfig: TypeAlias = (
    AntflyEmbedderConfig | BedrockEmbedderConfig | OllamaEmbedderConfig | OpenAIEmbedderConfig
)
CreatedIndex: TypeAlias = (
    CreatedFullTextIndex | CreatedEmbeddingsIndex | CreatedGraphIndex | CreatedAlgebraicIndex | CreatedRelationalIndex
)
GraphQueryInput: TypeAlias = GraphMatchQuery | GraphTraverseQuery | GraphShortestPathQuery | GraphKShortestPathsQuery
GraphQueriesInput: TypeAlias = GraphQueries | Mapping[str, GraphQueryInput | Mapping[str, Any]]
_CREATE_INDEX_REQUEST_TYPES = (
    CreateRelationalIndexRequest,
    CreateFullTextIndexRequest,
    CreateEmbeddingsIndexRequest,
    CreateGraphIndexRequest,
    CreateAlgebraicIndexRequest,
)
_CREATED_INDEX_TYPES = {
    "relational": CreatedRelationalIndex,
    "full_text": CreatedFullTextIndex,
    "embeddings": CreatedEmbeddingsIndex,
    "graph": CreatedGraphIndex,
    "algebraic": CreatedAlgebraicIndex,
}

MAX_GRAPH_HYDRATED_BINDINGS = 10_000


def _restore_admission_error(reason: str) -> AntflyResponseError:
    return AntflyResponseError(
        f"Restore admission is uncertain ({reason}). Reconcile the restore using the original idempotency key.",
        202,
    )


def _native_restore_identity(job: RestoreJob) -> tuple[object, ...]:
    return (
        job.destination_primary_key_policy_id,
        job.native_manifest_sha256,
        job.manifest_policy_generation,
        job.manifest_repository_id,
        job.manifest_mldsa_key_sha256,
        job.manifest_slhdsa_key_sha256,
    )


def _valid_restore_identity(job: RestoreJob) -> bool:
    return (
        isinstance(job.job_id, str)
        and re.fullmatch("[1-9][0-9]{0,18}", job.job_id) is not None
        and isinstance(job.phase, RestoreJobPhase)
        and isinstance(job.scope, RestoreJobScope)
        and type(job.created_at_ms) is int
    )


def _valid_restore_manifest(job: RestoreJob) -> bool:
    pin = job.table_manifest_sha256
    return isinstance(pin, Unset) or (
        isinstance(pin, str)
        and re.fullmatch("[0-9a-f]{64}", pin) is not None
        and _valid_restore_identity(job)
        and job.scope is RestoreJobScope.TABLE
        and all(isinstance(value, Unset) for value in _native_restore_identity(job))
    )


def _verify_pinned_restore(
    job: RestoreJob, policy: str | Unset, table_pin: str | Unset, backup_id: str, key: str | None
) -> None:
    if job.destination_primary_key_policy_id != policy:
        raise _restore_admission_error("destination key policy mismatch")
    # The API returns a catalog display name, which can differ from the request path.
    if (
        job.scope is not RestoreJobScope.TABLE
        or job.backup_id != backup_id
        or not isinstance(job.job_id, str)
        or not job.job_id.strip()
        or (isinstance(table_pin, Unset) and isinstance(job.table_name, Unset))
        or (
            not isinstance(job.table_name, Unset)
            and (not isinstance(job.table_name, str) or not job.table_name.strip())
        )
        or (key is not None and job.idempotency_key != key)
    ):
        raise _restore_admission_error("restore job identity mismatch")
    if isinstance(table_pin, Unset) and not _valid_signed_manifest(job):
        raise _restore_admission_error("invalid signed manifest identity")


def _valid_signed_manifest(job: RestoreJob) -> bool:
    def valid_pin(value: object) -> bool:
        return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value) is not None and value != "0" * 64

    generation = job.manifest_policy_generation
    digests = (job.native_manifest_sha256, job.manifest_mldsa_key_sha256, job.manifest_slhdsa_key_sha256)
    empty = hashlib.sha256(b"").hexdigest()
    return (
        isinstance(job.destination_primary_key_policy_id, str)
        and re.fullmatch("[0-9a-f]{32}", job.destination_primary_key_policy_id) is not None
        and job.destination_primary_key_policy_id != "0" * 32
        and type(generation) is int
        and 0 < generation < 1 << 64
        and valid_pin(job.manifest_repository_id)
        and all(valid_pin(digest) and digest != empty for digest in digests)
    )


def _check_restore_progress(job: RestoreJob) -> None:
    if (
        not _valid_restore_manifest(job)
        or not _valid_restore_identity(job)
        or (not isinstance(job.destination_primary_key_policy_id, Unset) and not _valid_signed_manifest(job))
    ):
        raise AntflyResponseError("invalid restore job identity or manifest pins", 200)


def verify_restore_progress(initial: RestoreJob, observed: RestoreJob) -> None:
    """Verify a poll, cancellation or replay against the original admission. Worker attempts may change."""
    _check_restore_progress(initial)
    _check_restore_progress(observed)
    if (
        initial.job_id != observed.job_id
        or initial.created_at_ms != observed.created_at_ms
        or initial.backup_id != observed.backup_id
        or initial.scope != observed.scope
        or initial.table_name != observed.table_name
        or initial.idempotency_key != observed.idempotency_key
        or initial.table_manifest_sha256 != observed.table_manifest_sha256
        or _native_restore_identity(initial) != _native_restore_identity(observed)
    ):
        raise AntflyResponseError("restore job identity or manifest pins changed", 200)


def _require_graph_table_qualifier(value: object, path: str) -> None:
    if not isinstance(value, str) or not any(char not in " \t\r\n" for char in value):
        raise AntflyException(f"{path} must contain a non-whitespace character")


def _validate_graph_hydration(value: Mapping[str, Any], path: str, *, binding_count: int | None = None) -> None:
    if "fields" in value and value.get("include_documents") is not True:
        raise AntflyException(f"{path}.fields requires include_documents=true")
    if binding_count is None or value.get("include_documents") is not True:
        return
    raw_limit = value.get("limit", 100)
    if type(raw_limit) is int and raw_limit * binding_count > MAX_GRAPH_HYDRATED_BINDINGS:
        raise AntflyException(
            f"{path} hydration requests {raw_limit * binding_count} binding documents; "
            f"the maximum is {MAX_GRAPH_HYDRATED_BINDINGS}"
        )


def _require_graph_edge_types(value: object, path: str) -> None:
    if value is None:
        return
    if not isinstance(value, list) or len(value) > MAX_GRAPH_EDGE_TYPES:
        raise AntflyException(f"{path} must contain at most {MAX_GRAPH_EDGE_TYPES} edge types")
    seen: set[str] = set()
    total_bytes = 0
    for index, edge_type in enumerate(value):
        if not isinstance(edge_type, str) or not edge_type:
            raise AntflyException(f"{path}[{index}] must be a non-empty valid UTF-8 string")
        try:
            encoded_len = len(edge_type.encode("utf-8"))
        except UnicodeEncodeError as exc:
            raise AntflyException(f"{path}[{index}] must be a non-empty valid UTF-8 string") from exc
        if edge_type in seen:
            raise AntflyException(f"{path} must not contain duplicate edge types")
        seen.add(edge_type)
        total_bytes += encoded_len
        if total_bytes > MAX_GRAPH_EDGE_TYPE_UTF8_BYTES:
            raise AntflyException(f"{path} must encode to at most {MAX_GRAPH_EDGE_TYPE_UTF8_BYTES} UTF-8 bytes")


def _validate_graph_edge_weight(value: Mapping[str, Any], path: str) -> None:
    if "edge_weight" not in value:
        return
    raw_range = value["edge_weight"]
    if not isinstance(raw_range, Mapping):
        raise AntflyException(f"{path}.edge_weight must be an object with min and/or max")
    if not raw_range or any(field not in {"min", "max"} for field in raw_range):
        raise AntflyException(f"{path}.edge_weight must contain min and/or max only")
    bounds: dict[str, float] = {}
    for field, label in (("min", "minimum"), ("max", "maximum")):
        if field not in raw_range:
            continue
        bound = raw_range[field]
        if isinstance(bound, bool) or not isinstance(bound, int | float):
            raise AntflyException(f"{path}.edge_weight.{field} must be a finite non-negative number")
        try:
            normalized = float(bound)
        except (OverflowError, ValueError) as exc:
            raise AntflyException(f"{path}.edge_weight.{field} must be a finite non-negative number") from exc
        if not math.isfinite(normalized) or normalized < 0:
            raise AntflyException(f"{path}.edge_weight.{field} must be a finite non-negative number")
        bounds[label] = normalized
    if bounds.get("minimum", 0) > bounds.get("maximum", math.inf):
        raise AntflyException(f"{path}.edge_weight.min must not exceed edge_weight.max")


def _validate_graph_path_objective(value: Mapping[str, Any], path: str) -> None:
    if "objective" not in value:
        return
    objective = value["objective"]
    if objective not in {"min_hops", "min_weight_sum", "max_weight_product"}:
        raise AntflyException(f"{path}.objective must be min_hops, min_weight_sum, or max_weight_product")


def _validate_graph_edges(edges: object, path: str) -> None:
    if not isinstance(edges, list):
        return
    for index, edge in enumerate(edges):
        if not isinstance(edge, Mapping):
            continue
        edge_path = f"{path}[{index}]"
        _require_graph_identifier(edge.get("from"), f"{edge_path}.from")
        _require_graph_identifier(edge.get("to"), f"{edge_path}.to")
        _validate_graph_direction(edge, edge_path)
        _require_graph_edge_types(edge.get("types"), f"{edge_path}.types")
        _validate_graph_edge_weight(edge, edge_path)


def _validate_graph_direction(value: Mapping[str, Any], path: str) -> None:
    if "direction" not in value:
        return
    direction = value["direction"]
    if not isinstance(direction, str) or direction not in {"out", "in", "both"}:
        raise AntflyException(f"{path}.direction must be out, in, or both")


def _validate_graph_match_identifiers(match: Mapping[str, Any], result: object, path: str) -> None:
    _require_graph_identifier(match.get("anchor"), f"{path}.match.anchor")

    nodes = match.get("nodes")
    if isinstance(nodes, Mapping):
        for alias, node in nodes.items():
            _require_graph_identifier(alias, f"{path}.match.nodes key")
            if isinstance(node, Mapping) and "table" in node:
                _require_graph_table_qualifier(node["table"], f"{path}.match.nodes[{alias!r}].table")

    edge_groups: list[tuple[object, str]] = [(match.get("edges"), f"{path}.match.edges")]
    where_groups: list[tuple[object, str, int]] = [(match.get("where"), f"{path}.match.where", 0)]
    optional = match.get("optional")
    if isinstance(optional, list):
        for index, optional_match in enumerate(optional):
            if not isinstance(optional_match, Mapping):
                continue
            optional_path = f"{path}.match.optional[{index}]"
            optional_nodes = optional_match.get("nodes")
            if isinstance(optional_nodes, Mapping):
                for alias, node in optional_nodes.items():
                    _require_graph_identifier(alias, f"{optional_path}.nodes key")
                    if isinstance(node, Mapping) and "table" in node:
                        _require_graph_table_qualifier(node["table"], f"{optional_path}.nodes[{alias!r}].table")
            edge_groups.append((optional_match.get("edges"), f"{optional_path}.edges"))
            where_groups.append((optional_match.get("where"), f"{optional_path}.where", 0))

    for edges, edges_path in edge_groups:
        _validate_graph_edges(edges, edges_path)

    while where_groups:
        where, where_path, depth = where_groups.pop()
        if where is None or not isinstance(where, Mapping):
            continue
        if depth >= 16:
            raise AntflyException(f"{where_path} exceeds the maximum graph predicate depth")
        conjunction = where.get("and")
        if isinstance(conjunction, list):
            where_groups.extend(
                (child, f"{where_path}.and[{index}]", depth + 1) for index, child in enumerate(conjunction)
            )
        not_equal = where.get("not_equal")
        if isinstance(not_equal, Mapping):
            for side in ("left", "right"):
                operand = not_equal.get(side)
                if isinstance(operand, Mapping):
                    _require_graph_identifier(operand.get("alias"), f"{where_path}.not_equal.{side}.alias")
        not_exists = where.get("not_exists")
        if isinstance(not_exists, Mapping):
            _validate_graph_edges(not_exists.get("edges"), f"{where_path}.not_exists.edges")

    if not isinstance(result, Mapping):
        return
    bindings = result.get("bindings")
    if isinstance(bindings, list):
        for index, alias in enumerate(bindings):
            _require_graph_identifier(alias, f"{path}.return.bindings[{index}]")
        _validate_graph_hydration(result, f"{path}.return", binding_count=len(bindings))
    aggregates = result.get("aggregates")
    if isinstance(aggregates, Mapping):
        for name, aggregate in aggregates.items():
            _require_graph_identifier(name, f"{path}.return.aggregates key")
            if not isinstance(aggregate, Mapping):
                continue
            count = aggregate.get("count")
            if count == "*":
                if "distinct" in aggregate:
                    raise AntflyException(f"{path}.return.aggregates[{name!r}].distinct is only valid for alias counts")
            else:
                _require_graph_identifier(count, f"{path}.return.aggregates[{name!r}].count")


def _serialize_graph_queries(graph_queries: GraphQueriesInput) -> dict[str, Any]:
    """Serialize typed canonical graph operations while preserving raw-map compatibility."""
    operations = graph_queries.to_dict() if isinstance(graph_queries, GraphQueries) else graph_queries
    if not operations:
        raise AntflyException("graph_queries must contain at least one named operation")
    if len(operations) > 64:
        raise AntflyException("graph_queries accepts at most 64 named operations")

    encoded: dict[str, Any] = {}
    match_queries = 0
    typed_queries = (GraphMatchQuery, GraphTraverseQuery, GraphShortestPathQuery, GraphKShortestPathsQuery)
    for name, query in operations.items():
        _require_graph_identifier(name, "graph_queries key")
        if isinstance(query, typed_queries):
            encoded_query = query.to_dict()
        elif isinstance(query, Mapping):
            encoded_query = dict(query)
        else:
            raise AntflyException(f"graph query {name!r} must be a generated graph query model or mapping")
        match = encoded_query.get("match")
        if isinstance(match, Mapping):
            match_queries += 1
            if match_queries > MAX_GRAPH_MATCH_QUERIES:
                raise AntflyException(f"graph_queries accepts at most {MAX_GRAPH_MATCH_QUERIES} match operations")
            _validate_graph_match_identifiers(match, encoded_query.get("return"), f"graph_queries[{name!r}]")
        traverse = encoded_query.get("traverse")
        if isinstance(traverse, Mapping):
            _validate_graph_direction(traverse, f"graph_queries[{name!r}].traverse")
            _require_graph_edge_types(traverse.get("edge_types"), f"graph_queries[{name!r}].traverse.edge_types")
            _validate_graph_edge_weight(traverse, f"graph_queries[{name!r}].traverse")
            start = traverse.get("start")
            if isinstance(start, Mapping) and isinstance(start.get("identities"), list):
                for index, identity in enumerate(start["identities"]):
                    if isinstance(identity, Mapping) and "table" in identity:
                        _require_graph_table_qualifier(
                            identity["table"],
                            f"graph_queries[{name!r}].traverse.start.identities[{index}].table",
                        )
            if isinstance(start, Mapping) and "result_ref" in start:
                path = f"graph_queries[{name!r}].traverse.start"
                result_ref = start.get("result_ref")
                if not isinstance(result_ref, str):
                    raise AntflyException(f"{path}.result_ref must be a string")
                prefix, separator, ref_name = result_ref.partition(".")
                graph_ref = separator and prefix in ("$graph", "$graph_results")
                if graph_ref:
                    _require_graph_identifier(ref_name, f"{path}.result_ref query name")
                elif result_ref not in ("$hits", "$fused", "$query_results") and not (
                    prefix == "$retrievers" and ref_name and "." not in ref_name
                ):
                    raise AntflyException(f"{path}.result_ref is invalid")
                binding = start.get("binding")
                if binding is not None:
                    if not graph_ref:
                        raise AntflyException(f"{path}.binding requires a $graph_results or $graph reference")
                    _require_graph_identifier(binding, f"{path}.binding")
            _validate_graph_hydration(traverse, f"graph_queries[{name!r}].traverse")
        for operation in ("shortest_path", "k_shortest_paths"):
            path_query = encoded_query.get(operation)
            if isinstance(path_query, Mapping):
                _validate_graph_direction(path_query, f"graph_queries[{name!r}].{operation}")
                operation_path = f"graph_queries[{name!r}].{operation}"
                _validate_graph_edge_weight(path_query, operation_path)
                _validate_graph_path_objective(path_query, operation_path)
                _require_graph_edge_types(
                    path_query.get("edge_types"),
                    f"graph_queries[{name!r}].{operation}.edge_types",
                )
                for endpoint in ("from", "to"):
                    identity = path_query.get(endpoint)
                    if isinstance(identity, Mapping) and "table" in identity:
                        _require_graph_table_qualifier(
                            identity["table"],
                            f"graph_queries[{name!r}].{operation}.{endpoint}.table",
                        )
                _validate_graph_hydration(path_query, operation_path)
        encoded[name] = encoded_query
    return encoded


def antfly_embedder(model: str, *, api_url: str | None = None) -> AntflyEmbedderConfig:
    """Build a typed Antfly inference embedder configuration."""
    return AntflyEmbedderConfig(
        provider=AntflyEmbedderConfigProvider.ANTFLY,
        model=model,
        api_url=api_url if api_url is not None else UNSET,
    )


def _read_limited_response(response: Response, max_bytes: int) -> tuple[bytes, bool]:
    body = bytearray()
    for chunk in response.iter_bytes():
        remaining = max_bytes - len(body)
        if len(chunk) > remaining:
            body.extend(chunk[:remaining])
            return bytes(body), True
        body.extend(chunk)
    return bytes(body), False


def _validate_extraction_v2_response(payload: dict[str, Any], request: dict[str, Any]) -> None:
    if type(payload.get("schema_version")) is not int or payload["schema_version"] != 2:
        raise ValueError("version 2 response has an invalid schema version")
    if not isinstance(payload.get("model"), str) or payload["model"] != request.get("model"):
        raise ValueError("version 2 response model does not match the request")
    inputs = request.get("inputs", request.get("documents"))
    rows = payload.get("data")
    if not isinstance(rows, list) or (inputs is not None and len(rows) != len(inputs)):
        raise ValueError("version 2 response has an invalid item cardinality")
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise ValueError(f"version 2 response item {index} must be an object")
        if "id" in row and not isinstance(row["id"], str):
            raise ValueError(f"version 2 response item {index} id must be a string")
        if inputs is not None and row.get("id") != inputs[index].get("id"):
            raise ValueError(f"version 2 response item {index} id does not match the request")


def _inference_error_from_payload(status_code: int, payload: object, message: str) -> InferenceAPIError:
    code: str | None = None
    retryable: bool | None = None
    input_index: int | None = None
    stage: str | None = None
    budget: str | None = None
    required_bytes: int | None = None
    limit_bytes: int | None = None
    if isinstance(payload, dict):
        code = payload.get("error") if isinstance(payload.get("error"), str) else None
        detail = payload.get("message")
        if isinstance(detail, str) and detail:
            message = f"{detail} ({code})" if code and detail != code else detail
        elif code:
            message = code
        if isinstance(payload.get("retryable"), bool):
            retryable = payload["retryable"]
        if type(payload.get("input_index")) is int and payload["input_index"] >= 0:
            input_index = payload["input_index"]
        if isinstance(payload.get("stage"), str):
            stage = payload["stage"]
        budget = payload.get("budget") if isinstance(payload.get("budget"), str) else None
        required_bytes = payload.get("required_bytes")
        if type(required_bytes) is not int or required_bytes < 0:
            required_bytes = None
        limit_bytes = payload.get("limit_bytes")
        if type(limit_bytes) is not int or limit_bytes < 0:
            limit_bytes = None
        reason = payload.get("reason")
        retry_after_ms = payload.get("retry_after_ms")
        if (
            status_code == 503
            and code is not None
            and retryable is True
            and isinstance(reason, str)
            and reason in {"inference_capacity", "inference_admission", "request_queue"}
            and type(retry_after_ms) is int
            and retry_after_ms > 0
        ):
            return InferenceCapacityError(code, message, reason, retry_after_ms)
    return InferenceAPIError(
        status_code,
        code,
        message,
        retryable,
        input_index,
        stage,
        budget=budget,
        required_bytes=required_bytes,
        limit_bytes=limit_bytes,
    )


def _raise_inference_error(response: Response) -> None:
    body, truncated = _read_limited_response(response, MAX_INFERENCE_ERROR_BYTES)
    message = body.decode("utf-8", errors="replace").strip()
    payload: object = None
    if not truncated:
        try:
            payload = json.loads(body)
        except (TypeError, ValueError):
            pass
    else:
        message = f"{response.reason_phrase or f'HTTP {response.status_code}'} (response body exceeded {MAX_INFERENCE_ERROR_BYTES} bytes)"
    if not message:
        message = response.reason_phrase or f"HTTP {response.status_code}"
    raise _inference_error_from_payload(response.status_code, payload, message)


def _iter_bounded_response_lines(response: Response, max_line_bytes: int) -> Iterator[bytes]:
    line = bytearray()
    for chunk in response.iter_bytes():
        offset = 0
        while offset < len(chunk):
            newline = chunk.find(b"\n", offset)
            end = len(chunk) if newline < 0 else newline
            piece = chunk[offset:end]
            if len(line) + len(piece) > max_line_bytes:
                raise AntflyException(f"generation SSE line exceeded {max_line_bytes} bytes")
            line.extend(piece)
            if newline < 0:
                break
            if line.endswith(b"\r"):
                del line[-1]
            yield bytes(line)
            line.clear()
            offset = newline + 1

    if line:
        if line.endswith(b"\r"):
            del line[-1]
        yield bytes(line)


def _decode_sse_value(value: bytes) -> str:
    try:
        return value.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise AntflyException("generation SSE stream contained invalid UTF-8") from exc


def _iter_sse_frames(response: Response) -> Iterator[tuple[str, str]]:
    event = ""
    data: list[str] = []
    data_bytes = 0

    for line in _iter_bounded_response_lines(response, MAX_GENERATION_SSE_LINE_BYTES):
        if line == b"":
            if data:
                yield event, "\n".join(data)
            event = ""
            data = []
            data_bytes = 0
            continue
        if line.startswith(b":"):
            continue

        field, separator, value = line.partition(b":")
        if separator and value.startswith(b" "):
            value = value[1:]
        if field == b"event":
            event = _decode_sse_value(value)
        elif field == b"data":
            data_bytes += (1 if data else 0) + len(value)
            if data_bytes > MAX_GENERATION_SSE_EVENT_BYTES:
                raise AntflyException(f"generation SSE event exceeded {MAX_GENERATION_SSE_EVENT_BYTES} bytes")
            data.append(_decode_sse_value(value))

    if data:
        yield event, "\n".join(data)


def _iter_generation_chunks(
    response: Response, *, request: InferenceGenerateRequest | None = None
) -> Iterator[InferenceGenerateChunk]:
    saw_context_attestation = False
    for event, data in _iter_sse_frames(response):
        if event == "error":
            try:
                payload = json.loads(data)
            except (TypeError, ValueError):
                payload = None
            if isinstance(payload, dict) and (
                isinstance(payload.get("error"), str) or isinstance(payload.get("message"), str)
            ):
                raise _inference_error_from_payload(response.status_code, payload, f"generation stream failed: {data}")
            raise AntflyException(f"generation stream failed: {data}")
        if data.strip() == "[DONE]":
            if request is not None and not saw_context_attestation:
                raise AntflyException("generation server did not attest the requested context policy")
            return
        try:
            payload = json.loads(data)
            if not isinstance(payload, dict):
                raise ValueError("event data must be a JSON object")
            chunk = InferenceGenerateChunk.from_dict(payload)
            if chunk.context is not UNSET:
                if request is not None:
                    _validate_context_attestation(request, chunk.context)
                saw_context_attestation = True
            elif request is not None and not saw_context_attestation and chunk.choices:
                raise AntflyException("generation server emitted content before attesting the requested context policy")
            yield chunk
        except (KeyError, TypeError, ValueError) as exc:
            raise AntflyException(f"generation stream returned invalid JSON: {exc}") from exc
    raise AntflyException("generation stream ended before [DONE]")


def _managed_generation(request: InferenceGenerateRequest) -> bool:
    return not isinstance(request.context_management, Unset) or not isinstance(request.kv_cache, Unset)


def _validate_context_attestation(request: InferenceGenerateRequest, diagnostics: Any) -> None:
    if not isinstance(request.context_management, Unset):
        if diagnostics.policy.value != request.context_management.mode.value:
            raise AntflyException("generation server attested a different context policy")
        if request.context_management.checkpoint is not UNSET and not diagnostics.checkpoint_applied:
            raise AntflyException("generation server did not attest the requested checkpoint")
    if not isinstance(request.kv_cache, Unset):
        if diagnostics.kv_cache_mode is UNSET or diagnostics.kv_cache_mode.value != request.kv_cache.mode.value:
            raise AntflyException("generation server attested a different KV cache policy")
        expected_version = "v1" if isinstance(request.kv_cache.version, Unset) else request.kv_cache.version.value
        if diagnostics.kv_cache_version is UNSET or diagnostics.kv_cache_version.value != expected_version:
            raise AntflyException("generation server attested a different KV cache version")


def _iter_chunk_embeddings(
    response: Response, continuation: str | None, expected_identity: str | None = None
) -> Iterator[ChunkEmbeddingContext | ChunkEmbeddingObject | ChunkEmbeddingResponse]:
    plan = continuation[:64] if continuation else None
    next_ordinal = int(continuation[65:]) if continuation else 0
    context: dict[str, Any] | None = None
    for raw in _iter_bounded_response_lines(response, MAX_EXTRACTION_RESPONSE_BYTES):
        if not raw.strip():
            continue
        event = json.loads(raw)
        if event.get("object") == "chunk.embedding.start":
            header = event["context"]
            if (
                context is not None
                or any(
                    not isinstance(header.get(key), str)
                    or len(header[key]) != 64
                    or any(c not in "0123456789abcdef" for c in header[key])
                    for key in ("plan_id", "model_identity", "model_revision", "source_fingerprint")
                )
                or header.get("start_ordinal") != next_ordinal
                or (plan is not None and plan != header["plan_id"])
                or (expected_identity is not None and expected_identity != header["model_identity"])
            ):
                raise AntflyException("invalid chunk stream context")
            context = header
            plan = header["plan_id"]
            yield ChunkEmbeddingContext.from_dict(header)
        elif event.get("object") == "chunk.embedding":
            if context is None:
                raise AntflyException("missing chunk stream context")
            item = event["data"]
            descriptor = item["descriptor"]
            prefix = descriptor["id"][:64]
            if (
                len(prefix) != 64
                or descriptor["id"] != f"{prefix}:{next_ordinal}"
                or descriptor["ordinal"] != next_ordinal
                or (plan is not None and prefix != plan)
            ):
                raise AntflyException("invalid chunk stream identity or order")
            plan = prefix
            next_ordinal += 1
            yield ChunkEmbeddingObject.from_dict(item)
        elif event.get("object") == "chunk.embedding.complete":
            terminal = event["response"]
            if (
                context is None
                or any(
                    terminal.get(key) != context.get(key)
                    for key in (
                        "model",
                        "model_identity",
                        "model_revision",
                        "source_fingerprint",
                        "source_version",
                        "task_type",
                        "start_ordinal",
                    )
                )
                or (context.get("dimensions") is not None and terminal.get("dimensions") != context["dimensions"])
                or terminal.get("object") != "chunk.embedding.list"
                or terminal.get("covered_through_ordinal") != next_ordinal
                or (plan is not None and terminal.get("plan_id") != plan)
            ):
                raise AntflyException("chunk terminal coverage mismatch")
            yield ChunkEmbeddingResponse.from_dict(terminal)
            return
        elif event.get("object") == "chunk.embedding.error":
            raise AntflyException(f"chunk stream initialization failed: {event.get('code')}")
        else:
            raise AntflyException("unknown chunk stream event")
    raise AntflyException("chunk stream ended before terminal coverage")


def normalize_base_url(base_url: str) -> str:
    """Return the Antfly server root URL for local or CloudAF endpoints."""
    trimmed = base_url.rstrip("/")
    if trimmed.endswith("/db/v1"):
        return trimmed[: -len("/db/v1")]
    if trimmed.endswith("/auth/v1"):
        return trimmed[: -len("/auth/v1")]
    if trimmed.endswith("/ai/v1"):
        return trimmed[: -len("/ai/v1")]
    return trimmed


class IndexOperations:
    """Resource-oriented index operations."""

    def __init__(self, client: "AntflyClient") -> None:
        self._client = client

    def publication(
        self,
        table: str,
        name: str,
        token: str,
        *,
        database: str | None = None,
        namespace: str | None = None,
    ) -> IndexPublicationStatus:
        """Observe the exact retained job without replaying DDL.

        Published is historical completion, not current query readiness.
        Supply both database and namespace for an explicit catalog scope.
        """
        if len(token) != 171 or any(not (c.isascii() and (c.isalnum() or c in "-_")) for c in token):
            raise ValueError("invalid index publication token")
        if (database is None) != (namespace is None):
            raise ValueError("database and namespace must be supplied together")
        prefix = "/db/v1"
        if database is not None and namespace is not None:
            prefix += f"/databases/{quote(database, safe='')}/namespaces/{quote(namespace, safe='')}"
        result = self._client._request(
            "GET",
            f"{prefix}/tables/{quote(table, safe='')}/indexes/{quote(name, safe='')}/publication",
            headers={"X-Antfly-Index-Publication-Token": token},
            _max_response_bytes=16 << 10,
            _expected_status=200,
        )
        try:
            status = IndexPublicationStatus.from_dict(result)
        except (KeyError, TypeError, ValueError) as exc:
            raise AntflyException("invalid index publication response") from exc
        if (
            status.publication_token != token
            or status.index_name != name
            or status.index_type is not IndexPublicationStatusIndexType.RELATIONAL
            or not isinstance(status.replication_pending, bool)
            or (status.replication_pending and status.state is not IndexPublicationState.ADMISSION_UNKNOWN)
        ):
            raise AntflyException("index publication response identity or confirmation mismatch")
        return status

    def retry(self, table: str, name: str, request: IndexMaintenanceRequest) -> IndexMaintenanceResponse:
        """Resume failed maintenance using exact status proofs, without automatic retries.

        Owner admissions are independently atomic. After a partial/lost
        acknowledgement, resubmit the identical request; do not refresh proofs.
        """
        return self._maintain("retry", table, name, request)

    def repair(self, table: str, name: str, request: IndexMaintenanceRequest) -> IndexMaintenanceResponse:
        """Start primary-authoritative repair with exact status proofs.

        Selected owners do not form one global transaction. After an ambiguous
        acknowledgement, resubmit the identical request rather than new proofs.
        """
        return self._maintain("repair", table, name, request)

    def _maintain(
        self, action: str, table: str, name: str, request: IndexMaintenanceRequest
    ) -> IndexMaintenanceResponse:
        from .index_maintenance import validate_request, validate_response

        groups = validate_request(request)
        result = self._client._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/indexes/{quote(name, safe='')}/{action}",
            json=request.to_dict(),
            _max_response_bytes=32 << 10,
            _expected_status=200,
        )
        return validate_response(result, groups)

    def create(
        self,
        table: str,
        name: str,
        config: CreateIndexRequest | Mapping[str, Any],
    ) -> CreatedIndex:
        """Create an index and return its typed normalized configuration.

        Generated request models provide type checking and editor completion.
        Mappings remain accepted for compatibility with existing callers.
        """
        payload = config.to_dict() if isinstance(config, _CREATE_INDEX_REQUEST_TYPES) else dict(config)
        if "name" in payload:
            raise ValueError("index name is owned by the path; pass it as the name argument")
        if not isinstance(payload.get("type"), str) or not payload["type"]:
            raise ValueError("index config requires a non-empty type")
        validate_create_index_request_relationships(payload)
        result = self._client._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/indexes/{quote(name, safe='')}",
            json=payload,
        )
        if not isinstance(result, dict):
            raise AntflyException("create index returned an invalid response")
        try:
            discriminator = result.get("type")
            if not isinstance(discriminator, str):
                raise ValueError("missing string discriminator 'type'")
            response_type = _CREATED_INDEX_TYPES.get(discriminator)
            if response_type is None:
                raise ValueError(f"unsupported index type {discriminator!r}")
            return response_type.from_dict(result)
        except (KeyError, TypeError, ValueError) as exc:
            raise AntflyException(f"create index returned an invalid response: {exc}") from exc

    def list(self, table: str) -> list[dict[str, Any]]:
        """List all indexes on a table."""
        result = self._client._request("GET", f"/db/v1/tables/{quote(table, safe='')}/indexes")
        if not isinstance(result, list):
            raise AntflyException("list indexes returned an invalid response")
        return result

    def get(self, table: str, name: str) -> dict[str, Any]:
        """Get index configuration and readiness status."""
        result = self._client._request("GET", f"/db/v1/tables/{quote(table, safe='')}/indexes/{quote(name, safe='')}")
        if not isinstance(result, dict):
            raise AntflyException("get index returned an invalid response")
        return result

    def drop(self, table: str, name: str) -> None:
        """Drop an index."""
        self._client._request("DELETE", f"/db/v1/tables/{quote(table, safe='')}/indexes/{quote(name, safe='')}")


def _sql_catalog_receipt(body: dict[str, Any]) -> SQLCatalogOperationReceipt:
    if not isinstance(body, dict):
        raise ValueError("Invalid SQL catalog receipt")
    for key in ("database", "namespace", "name", "recovery_token"):
        if not isinstance(body.get(key), str) or not body[key]:
            raise ValueError("Invalid SQL catalog receipt identity")
    if len(body["recovery_token"].encode("utf-8")) > 8192:
        raise ValueError("Invalid SQL catalog recovery token")
    for key in ("object_id", "generation", "catalog_revision"):
        if key in body:
            value = body[key]
            if (
                not isinstance(value, str)
                or not value.isascii()
                or not value.isdecimal()
                or len(value) > 20
                or str(int(value)) != value
                or int(value) > (1 << 64) - 1
            ):
                raise ValueError("Invalid SQL catalog receipt integer")
    return SQLCatalogOperationReceipt.from_dict(body)


class GraphExecutionError(AntflyException):
    """Cypher diagnostic with UTF-8 spans and a server-confirmed write outcome."""

    def __init__(self, status_code: int, diagnostic: dict[str, Any]) -> None:
        self.status_code = status_code
        self.diagnostic = diagnostic
        super().__init__(f"Graph query failed ({diagnostic.get('code')}): {diagnostic.get('message')}")


class SQLExecutionError(AntflyException):
    """SQLSTATE diagnostic and optional native transaction reconciliation receipt."""

    def __init__(
        self, status_code: int, diagnostic: SQLDiagnostic, catalog_receipt: SQLCatalogOperationReceipt | None = None
    ) -> None:
        self.status_code = status_code
        self.diagnostic = diagnostic
        self.catalog_receipt = catalog_receipt
        super().__init__(f"SQL execution failed ({diagnostic.code}): {diagnostic.message}")


class AntflyClient:
    """High-level client for Antfly database and inference APIs."""

    def __init__(
        self,
        base_url: str,
        username: str | None = None,
        password: str | None = None,
        api_key: tuple[str, str] | None = None,
        token: str | None = None,
        timeout: float = 30.0,
        max_write_request_bytes: int = DEFAULT_WRITE_MAX_REQUEST_BYTES,
        max_json_response_bytes: int = DEFAULT_MAX_JSON_RESPONSE_BYTES,
        max_error_response_bytes: int = DEFAULT_MAX_ERROR_RESPONSE_BYTES,
        max_concurrent_requests: int | None = None,
        max_queued_requests: int = 100,
        max_queue_wait: float = 1.0,
    ):
        """
        Initialize Antfly client.

        Supports three authentication methods (mutually exclusive):
        - Basic auth: provide ``username`` and ``password``
        - API key: provide ``api_key`` as ``(key_id, key_secret)``
        - Token: provide ``token``

        Args:
            base_url: Base URL of the Antfly server or CloudAF proxy
            username: Username for basic authentication (optional)
            password: Password for basic authentication (optional)
            api_key: Tuple of (key_id, key_secret) for API key authentication (optional)
            token: Token string for token authentication (optional)
            timeout: Request timeout in seconds
            max_write_request_bytes: Maximum encoded JSON bytes for write requests
            max_json_response_bytes: Maximum bytes read for a successful JSON response
            max_error_response_bytes: Maximum bytes read from an error response
            max_concurrent_requests: Maximum operations holding HTTP responses
            max_queued_requests: Maximum operations waiting for local admission
            max_queue_wait: Maximum local admission wait in seconds, within timeout
        """
        if max_json_response_bytes <= 0 or max_error_response_bytes <= 0:
            raise ValueError("response byte limits must be positive")
        if max_concurrent_requests is not None and (
            isinstance(timeout, bool)
            or not isinstance(timeout, (int, float))
            or not math.isfinite(timeout)
            or timeout <= 0
        ):
            raise ValueError("timeout must be finite and positive")
        self._admission = Admission(max_concurrent_requests, max_queued_requests, max_queue_wait)
        self._bounded = max_concurrent_requests is not None
        self._request_timeout = timeout
        # The generated owner's lazy pool construction is not synchronized.
        # Serialize construction and close, while network work remains concurrent.
        self._transport_lock = threading.Lock()
        self.base_url = normalize_base_url(base_url)
        self.max_write_request_bytes = max_write_request_bytes
        self.max_json_response_bytes = max_json_response_bytes
        self.max_error_response_bytes = max_error_response_bytes

        httpx_args: dict[str, Any] = {}

        if api_key is not None:
            key_id, key_secret = api_key
            encoded = base64.b64encode(f"{key_id}:{key_secret}".encode()).decode()
            self._client = AuthenticatedClient(
                base_url=self.base_url,
                token=encoded,
                prefix="ApiKey",
                timeout=Timeout(timeout),
                httpx_args=httpx_args,
            )
        elif token is not None:
            self._client = AuthenticatedClient(
                base_url=self.base_url,
                token=token,
                prefix="Bearer",
                timeout=Timeout(timeout),
                httpx_args=httpx_args,
            )
        else:
            if username and password:
                httpx_args["auth"] = (username, password)

            self._client = Client(
                base_url=self.base_url,
                timeout=Timeout(timeout),
                httpx_args=httpx_args,
            )
        from .memory import MemoryOperations

        self.memory = MemoryOperations(self)
        self.indexes = IndexOperations(self)
        from .cypher import GraphOperations

        self.graphs = GraphOperations(self)
        from .resolvers import CurationProposalOperations, EntityOperations, ResolverOperations

        self.resolvers = ResolverOperations(self)
        self.entities = EntityOperations(self)
        self.curation_proposals = CurationProposalOperations(self)

    def close(self) -> None:
        """Release this client's pooled HTTP connections. May be called repeatedly."""
        self._admission.close()
        with self._transport_lock:
            self._client.get_httpx_client().close()

    def __enter__(self) -> "AntflyClient":
        """Reuse one HTTP connection pool for the lifetime of this context."""
        with self._transport_lock:
            self._client.get_httpx_client()
        return self

    def __exit__(self, *args: Any, **kwargs: Any) -> None:
        self.close()

    @contextmanager
    def _stream(self, method: str, path: str, **kwargs: Any) -> Iterator[Response]:
        # A shared HTTPX client can carry cookies and redirect defaults from
        # unrelated calls. Apply recovery policy after merging client headers.
        recovery = path.startswith("/db/v1/") and re.fullmatch(
            r"/db/v1/(?:backups?|restore(?:/jobs(?:/[^/]+)?)?|(?:databases/[^/]+/namespaces/[^/]+/)?tables/[^/]+/(?:backup|restore))",
            path,
        )
        if recovery:
            kwargs["follow_redirects"] = False
        if not self._bounded:
            if encode_content := kwargs.pop("_encode_content", None):
                kwargs["content"] = encode_content()
            with self._transport_lock:
                transport = self._client.get_httpx_client()
            if recovery:
                send_options = {key: kwargs.pop(key) for key in ("auth", "follow_redirects") if key in kwargs}
                request = transport.build_request(method, path, **kwargs)
                request.headers.pop("cookie", None)
                response = transport.send(request, stream=True, **send_options)
                try:
                    yield response
                finally:
                    response.close()
            else:
                with transport.stream(method, path, **kwargs) as response:
                    yield response
            return
        limits = Timeout(kwargs.pop("timeout", self._request_timeout))
        phases = (limits.connect, limits.read, limits.write, limits.pool)
        finite_phases = [value for value in phases if value is not None]
        budget = min(self._request_timeout, max(finite_phases)) if finite_phases else self._request_timeout
        deadline = time.monotonic() + budget
        with self._admission.acquire(deadline):
            # Large encoded bodies belong to admitted work, rather than every
            # caller that may ultimately be refused by the bounded queue.
            if encode_content := kwargs.pop("_encode_content", None):
                kwargs["content"] = encode_content()
            with self._transport_lock:
                transport = self._client.get_httpx_client()
            # HTTPX encodes normal json= bodies inside build_request. Sample the
            # remaining budget after that work, immediately before transmission.
            send_options = {key: kwargs.pop(key) for key in ("auth", "follow_redirects") if key in kwargs}
            request = transport.build_request(method, path, **kwargs)
            if recovery:
                request.headers.pop("cookie", None)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise ClientCapacityError("deadline_exceeded")
            # Admission never restarts the request's budget. HTTPX applies
            # these remaining limits to its individual I/O phases.
            request.extensions["timeout"] = Timeout(
                connect=min(limits.connect, remaining) if limits.connect is not None else remaining,
                read=min(limits.read, remaining) if limits.read is not None else remaining,
                write=min(limits.write, remaining) if limits.write is not None else remaining,
                pool=min(limits.pool, remaining) if limits.pool is not None else remaining,
            ).as_dict()
            response = transport.send(request, stream=True, **send_options)
            try:
                yield response
            finally:
                response.close()

    def _request(
        self,
        method: str,
        path: str,
        *,
        _max_response_bytes: int | None = None,
        _max_error_response_bytes: int | None = None,
        _expected_status: int | None = None,
        _backup: bool = False,
        _response_headers: dict[str, str] | None = None,
        _include_status: bool = False,
        **kwargs: Any,
    ) -> Any:
        """Make an HTTP request using the underlying httpx client.

        Args:
            method: HTTP method
            path: URL path (relative to base_url)
            **kwargs: Additional arguments passed to httpx

        Returns:
            Parsed JSON response

        Raises:
            AntflyException: If the request fails
        """
        with self._stream(method, path, **kwargs) as response:
            if response.status_code >= 400 or (
                _expected_status is not None and response.status_code != _expected_status
            ):
                if path.startswith("/ai/v1/"):
                    _raise_inference_error(response)
                error_limit = self.max_error_response_bytes
                if _max_error_response_bytes is not None:
                    error_limit = min(error_limit, _max_error_response_bytes)
                body, truncated = _read_limited_response(response, error_limit)
                if truncated:
                    msg = (
                        f"{response.reason_phrase or f'HTTP {response.status_code}'} "
                        f"(response body exceeded {error_limit} bytes)"
                    )
                else:
                    text = body.decode("utf-8", errors="replace")
                    error_body: dict[str, Any] | None = None
                    try:
                        parsed_error = json.loads(body)
                        error_body = parsed_error if isinstance(parsed_error, dict) else None
                        error = error_body.get("error") if isinstance(error_body, dict) else None
                        msg = error if isinstance(error, str) else text
                    except (TypeError, ValueError):
                        msg = text
                    if not msg:
                        msg = response.reason_phrase or f"HTTP {response.status_code}"
                    if _backup and error_body is not None:
                        detail = error_body.get("message")
                        raise BackupError(
                            response.status_code, detail if isinstance(detail, str) and detail else msg, error_body
                        )
                    if (path == "/db/v1/sql" or path.startswith("/db/v1/sql/")) and error_body is not None:
                        receipt_body = error_body.get("catalog_receipt")
                        if isinstance(receipt_body, dict):
                            try:
                                receipt = _sql_catalog_receipt(receipt_body)
                            except (KeyError, TypeError, ValueError):
                                receipt = None
                            if receipt is not None:
                                diagnostic_body = receipt_body.get("diagnostic")
                                if (
                                    not isinstance(diagnostic_body, dict)
                                    or not isinstance(diagnostic_body.get("code"), str)
                                    or len(diagnostic_body["code"]) != 5
                                    or not isinstance(diagnostic_body.get("message"), str)
                                ):
                                    diagnostic_body = {
                                        "code": "40003",
                                        "message": "SQL catalog outcome is unknown; observe the recovery token without replaying DDL",
                                    }
                                diagnostic_body = {**diagnostic_body, "retryable": False}
                                raise SQLExecutionError(
                                    response.status_code, SQLDiagnostic.from_dict(diagnostic_body), receipt
                                )
                    if path.startswith("/db/v1/graphs/") and path.endswith("/query") and error_body is not None:
                        raise GraphExecutionError(response.status_code, error_body)
                    if (
                        (path == "/db/v1/sql" or path.startswith("/db/v1/sql/"))
                        and error_body is not None
                        and isinstance(error_body.get("code"), str)
                        and len(error_body["code"]) == 5
                        and isinstance(error_body.get("message"), str)
                    ):
                        raise SQLExecutionError(response.status_code, SQLDiagnostic.from_dict(error_body))
                    if (
                        response.status_code == 429
                        and error_body is not None
                        and error_body.get("code") == "storage_resource_exhausted"
                        and error_body.get("retryable") is True
                    ):
                        retry_after_ms = error_body.get("retry_after_ms")
                        retry_after_ms = (
                            retry_after_ms
                            if isinstance(retry_after_ms, int)
                            and not isinstance(retry_after_ms, bool)
                            and retry_after_ms > 0
                            else 0
                        )
                        retry_after_header = response.headers.get("Retry-After")
                        try:
                            retry_after_seconds = int(retry_after_header) if retry_after_header else None
                        except ValueError:
                            retry_after_seconds = None
                        if retry_after_seconds is not None and retry_after_seconds <= 0:
                            retry_after_seconds = None
                        if retry_after_ms == 0 and retry_after_seconds is not None:
                            retry_after_ms = retry_after_seconds * 1000
                        detail = error_body.get("message")
                        raise StorageResourceExhaustedError(
                            detail if isinstance(detail, str) and detail else msg,
                            retry_after_ms,
                            retry_after_seconds,
                        )
                    if (
                        response.status_code == 503
                        and error_body is not None
                        and error_body.get("error") in INDEX_MUTATION_TEMPORARILY_UNAVAILABLE_CODES
                        and error_body.get("retryable") is True
                    ):
                        retry_after_header = response.headers.get("Retry-After")
                        try:
                            retry_after_seconds = int(retry_after_header) if retry_after_header else None
                        except ValueError:
                            retry_after_seconds = None
                        if retry_after_seconds is not None and retry_after_seconds <= 0:
                            retry_after_seconds = None
                        code = error_body["error"]
                        detail = error_body.get("message")
                        raise IndexMutationTemporarilyUnavailableError(
                            code,
                            detail if isinstance(detail, str) and detail else msg,
                            retry_after_seconds,
                        )
                error_class = AntflyNotFoundError if response.status_code == 404 else AntflyHTTPError
                raise error_class(response.status_code, msg)
            if _response_headers is not None:
                _response_headers.update(response.headers)
            if response.status_code == 204:
                return (204, None) if _include_status else None

            response_limit = (
                min(self.max_json_response_bytes, _max_response_bytes)
                if _max_response_bytes is not None
                else self.max_json_response_bytes
            )
            body, truncated = _read_limited_response(response, response_limit)
            if truncated:
                raise AntflyResponseError(f"response exceeded {response_limit} bytes", response.status_code)
            try:
                data = json.loads(body)
                return (response.status_code, data) if _include_status else data
            except (TypeError, ValueError) as exc:
                raise AntflyResponseError("response returned invalid JSON", response.status_code) from exc

    def _encode_write_request(self, operation: str, body: dict[str, Any]) -> bytes:
        encoded = json.dumps(body, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
        if self.max_write_request_bytes <= 0:
            return encoded
        if len(encoded) > self.max_write_request_bytes:
            raise AntflyException(
                f"{operation} request encoded to {len(encoded)} bytes, exceeding max write request size "
                f"{self.max_write_request_bytes}"
            )
        return encoded

    def decide(
        self, request: InferenceDecideRequest | GeneratedDecideRequest | Mapping[str, Any]
    ) -> InferenceDecideResponse:
        """Answer named choice, multi-choice, score, and predicate questions."""
        body = (
            request.to_dict()
            if isinstance(request, (InferenceDecideRequest, GeneratedDecideRequest))
            else dict(request)
        )
        with self._stream("POST", "/ai/v1/decisions", json=body, headers={"Accept": "application/json"}) as response:
            if response.status_code < 200 or response.status_code >= 300:
                _raise_inference_error(response)
            raw, truncated = _read_limited_response(response, self.max_json_response_bytes)
            if truncated:
                raise AntflyException(f"decision response exceeded {self.max_json_response_bytes} bytes")
            try:
                payload = json.loads(raw)
                if not isinstance(payload, dict):
                    raise ValueError("response must be a JSON object")
                return InferenceDecideResponse.from_dict(payload)
            except (KeyError, TypeError, ValueError, AttributeError) as exc:
                raise AntflyException(f"decision returned invalid JSON: {exc}") from exc

    def read(self, request: InferenceReadRequest | Mapping[str, Any]) -> InferenceReadResponse:
        """Read images, complete documents, or audio with a capable model."""
        body = request.to_dict() if isinstance(request, InferenceReadRequest) else dict(request)
        with self._stream("POST", "/ai/v1/read", json=body, headers={"Accept": "application/json"}) as response:
            if response.status_code < 200 or response.status_code >= 300:
                _raise_inference_error(response)
            raw, truncated = _read_limited_response(response, self.max_json_response_bytes)
            if truncated:
                raise AntflyException(f"read response exceeded {self.max_json_response_bytes} bytes")
            try:
                payload = json.loads(raw)
                if not isinstance(payload, dict) or payload.get("object") != "list":
                    raise ValueError("response must be a canonical read list")
                return InferenceReadResponse.from_dict(payload)
            except (KeyError, TypeError, ValueError) as exc:
                raise AntflyException(f"read returned invalid JSON: {exc}") from exc

    def extract(
        self, request: ExtractionRequest | GeneratedExtractionRequest | Mapping[str, Any]
    ) -> ExtractionResponse:
        """Run canonical atomic extraction, preserving explicit schema versions.

        Mapping input preserves omitted options, explicit null and empty
        replacements. For generated model inputs, use ``from_dict`` or UNSET
        for omitted fields so legacy constructor defaults remain explicit.
        """
        body = (
            request.to_dict() if isinstance(request, (ExtractionRequest, GeneratedExtractionRequest)) else dict(request)
        )
        with self._stream("POST", "/ai/v1/extract", json=body, headers={"Accept": "application/json"}) as response:
            if response.status_code < 200 or response.status_code >= 300:
                _raise_inference_error(response)
            limit = min(self.max_json_response_bytes, MAX_EXTRACTION_RESPONSE_BYTES)
            raw, truncated = _read_limited_response(response, limit)
            if truncated:
                raise AntflyException(f"extraction response exceeded {limit} bytes")
            try:
                payload = json.loads(raw)
                if not isinstance(payload, dict) or payload.get("object") != "extraction":
                    raise ValueError("response must be a canonical extraction object")
                if body.get("schema_version") == 2 and body.get("method") != "generated":
                    _validate_extraction_v2_response(payload, body)
                return ExtractionResponse.from_dict(payload)
            except (KeyError, TypeError, ValueError) as exc:
                raise AntflyException(f"extraction returned invalid JSON: {exc}") from exc

    def extract_v2(self, request: Mapping[str, Any]) -> ExtractionResponse:
        """Run strict mixed-task extraction with whole per-input replacements.

        Plain mappings retain omitted fields without injecting the legacy
        generated classifier's NLI template or mode defaults.
        """
        body = dict(request)
        body["schema_version"] = 2
        return self.extract(body)

    def generate(self, request: InferenceGenerateRequest) -> InferenceGenerateResponse:
        """Generate one non-streaming chat completion."""
        body = request.to_dict()
        body["stream"] = False
        with self._stream(
            "POST",
            "/ai/v1/generate",
            json=body,
            headers={"Accept": "application/json"},
        ) as response:
            if response.status_code < 200 or response.status_code >= 300:
                _raise_inference_error(response)
            raw, truncated = _read_limited_response(response, MAX_GENERATION_RESPONSE_BYTES)
            if truncated:
                raise AntflyException(f"generation response exceeded {MAX_GENERATION_RESPONSE_BYTES} bytes")
            try:
                payload = json.loads(raw)
                if not isinstance(payload, dict):
                    raise ValueError("response must be a JSON object")
                result = InferenceGenerateResponse.from_dict(payload)
                if _managed_generation(request) and result.context is UNSET:
                    raise AntflyException("generation server did not attest the requested context policy")
                if result.context is not UNSET:
                    _validate_context_attestation(request, result.context)
                return result
            except (KeyError, TypeError, ValueError) as exc:
                raise AntflyException(f"generation returned invalid JSON: {exc}") from exc

    def prepare_chat_context(self, request: InferenceContextPrepareRequest) -> InferenceContextPrepareResponse:
        """Inspect, window, or compact chat context using the server's declared capabilities."""
        with self._stream(
            "POST",
            "/ai/v1/generate/context/prepare",
            json=request.to_dict(),
            headers={"Accept": "application/json"},
        ) as response:
            if response.status_code < 200 or response.status_code >= 300:
                _raise_inference_error(response)
            raw, truncated = _read_limited_response(response, MAX_GENERATION_RESPONSE_BYTES)
            if truncated:
                raise AntflyException(f"context preparation response exceeded {MAX_GENERATION_RESPONSE_BYTES} bytes")
            try:
                payload = json.loads(raw)
                if not isinstance(payload, dict):
                    raise ValueError("response must be a JSON object")
                return InferenceContextPrepareResponse.from_dict(payload)
            except (KeyError, TypeError, ValueError) as exc:
                raise AntflyException(f"context preparation returned invalid JSON: {exc}") from exc

    @contextmanager
    def generate_stream(self, request: InferenceGenerateRequest) -> Iterator[Iterator[InferenceGenerateChunk]]:
        """Open a context-managed SSE generation stream."""
        body = request.to_dict()
        body["stream"] = True
        with self._stream(
            "POST",
            "/ai/v1/generate",
            json=body,
            headers={"Accept": "text/event-stream"},
        ) as response:
            if response.status_code < 200 or response.status_code >= 300:
                _raise_inference_error(response)
            content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
            if content_type != "text/event-stream":
                raise AntflyException(f"generation stream returned content type {content_type!r}")
            yield _iter_generation_chunks(
                response,
                request=request if _managed_generation(request) else None,
            )

    def prepare_native_kv_checkpoint(
        self, request: InferenceGenerateRequest, destination: str | Path, *, encoding: str = "f16"
    ) -> NativeKvCheckpoint:
        """Stream a same-model KV checkpoint to disk and publish it atomically.

        The client timeout must cover prompt ingestion and compaction. An
        unchanged fallback is reported in the returned metadata. Failed or
        truncated transfers leave an existing destination intact.
        """
        from .native_kv import CHUNK_BYTES, CONTENT_TYPE, ChunkReader, receive_checkpoint

        if encoding not in ("f32", "f16", "fp8", "rotated4"):
            raise ValueError("checkpoint encoding must be f32, f16, fp8, or rotated4")

        body = request.to_dict()
        body["stream"] = False
        with self._stream(
            "POST",
            "/ai/v1/generate/context/checkpoint",
            json=body,
            headers={"Accept": CONTENT_TYPE, "X-Antfly-KV-Encoding": encoding},
            follow_redirects=False,
        ) as response:
            if response.status_code != 200:
                _raise_inference_error(response)
            content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
            if content_type != CONTENT_TYPE:
                raise AntflyException(f"checkpoint export returned content type {content_type!r}")
            try:
                return receive_checkpoint(ChunkReader(response.iter_bytes(CHUNK_BYTES)), destination, request.model)
            except (OSError, ValueError, TypeError, KeyError) as exc:
                raise AntflyException(f"invalid or incomplete checkpoint export: {exc}") from exc

    @contextmanager
    def _native_kv_resume_response(
        self, request: InferenceGenerateRequest, checkpoint: str | Path | NativeKvCheckpoint, *, stream: bool
    ) -> Iterator[Response]:
        from .native_kv import CONTENT_TYPE, checkpoint_upload

        path = checkpoint.path if isinstance(checkpoint, NativeKvCheckpoint) else Path(checkpoint)
        body = request.to_dict()
        body["stream"] = stream
        try:
            with path.open("rb") as source:
                length, chunks = checkpoint_upload(source, body)
                with self._stream(
                    "POST",
                    "/ai/v1/generate/context/resume",
                    content=chunks,
                    headers={
                        "Content-Type": CONTENT_TYPE,
                        "Content-Length": str(length),
                        "Accept": "text/event-stream" if stream else "application/json",
                    },
                    follow_redirects=False,
                ) as response:
                    if response.status_code != 200:
                        _raise_inference_error(response)
                    expected = "text/event-stream" if stream else "application/json"
                    content_type = response.headers.get("content-type", "").partition(";")[0].strip().lower()
                    if content_type != expected:
                        raise AntflyException(f"checkpoint resume returned content type {content_type!r}")
                    yield response
        except (OSError, ValueError, TypeError, KeyError) as exc:
            raise AntflyException(f"invalid or incomplete checkpoint resume: {exc}") from exc

    def resume_native_kv_checkpoint(
        self, request: InferenceGenerateRequest, checkpoint: str | Path | NativeKvCheckpoint
    ) -> InferenceGenerateResponse:
        """Resume using full messages whose rendered tokens extend the saved prefix."""
        with self._native_kv_resume_response(request, checkpoint, stream=False) as response:
            raw, truncated = _read_limited_response(response, MAX_GENERATION_RESPONSE_BYTES)
            if truncated:
                raise AntflyException(f"generation response exceeded {MAX_GENERATION_RESPONSE_BYTES} bytes")
            payload = json.loads(raw)
            if not isinstance(payload, dict):
                raise AntflyException("checkpoint resume must return a JSON object")
            return InferenceGenerateResponse.from_dict(payload)

    @contextmanager
    def resume_native_kv_checkpoint_stream(
        self, request: InferenceGenerateRequest, checkpoint: str | Path | NativeKvCheckpoint
    ) -> Iterator[Iterator[InferenceGenerateChunk]]:
        """Stream a continuation; leaving the context closes the response and file."""
        with self._native_kv_resume_response(request, checkpoint, stream=True) as response:
            yield _iter_generation_chunks(response)

    def chunk_and_embed(self, request: Mapping[str, Any]) -> ChunkEmbeddingResponse:
        """Plan and embed text, PDF, image, GIF, audio or video with provenance.

        Check status/gaps/next_continuation before certifying source coverage.
        """
        body = dict(request)
        if not body.get("embedding"):
            raise ValueError("chunk embedding target is required")
        body["stream"] = False
        with self._stream("POST", "/ai/v1/chunk", json=body, headers={"Accept": "application/json"}) as response:
            if not 200 <= response.status_code < 300:
                _raise_inference_error(response)
            raw, truncated = _read_limited_response(response, MAX_EXTRACTION_RESPONSE_BYTES)
            if truncated:
                raise AntflyException("chunk embedding response exceeded 16 MiB; use streaming")
            payload = json.loads(raw)
            if not isinstance(payload, dict) or payload.get("object") != "chunk.embedding.list":
                raise AntflyException("unexpected chunk embedding response")
            return ChunkEmbeddingResponse.from_dict(payload)

    @contextmanager
    def chunk_and_embed_stream(
        self, request: Mapping[str, Any]
    ) -> Iterator[Iterator[ChunkEmbeddingContext | ChunkEmbeddingObject | ChunkEmbeddingResponse]]:
        """Consume with backpressure; only the final response confirms coverage.

        Exiting the context early closes the source. Interrupted streams raise;
        callers deduplicate acknowledged chunk IDs when resuming.
        """
        body = dict(request)
        if not body.get("embedding"):
            raise ValueError("chunk embedding target is required")
        body["stream"] = True
        with self._stream("POST", "/ai/v1/chunk", json=body, headers={"Accept": "application/x-ndjson"}) as response:
            if not 200 <= response.status_code < 300:
                _raise_inference_error(response)
            if response.headers.get("content-type", "").partition(";")[0].strip() != "application/x-ndjson":
                raise AntflyException("expected chunk embedding NDJSON stream")
            yield _iter_chunk_embeddings(response, body.get("continuation"), body["embedding"].get("model_identity"))

    # Table operations

    def backup_table(self, table: str, request: BackupRequest) -> BackupTableResponse201:
        """Submit once. On an ambiguous BackupError, reconcile the retained artifact before retrying."""
        body = self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/backup",
            json=request.to_dict(),
            _expected_status=201,
            _backup=True,
        )
        if not isinstance(body, dict):
            raise AntflyResponseError("invalid table backup response", 201)
        return BackupTableResponse201.from_dict(body)

    def backup_cluster(self, request: ClusterBackupRequest) -> ClusterBackupResponse:
        """Inspect the overall status and each table outcome even on HTTP 200."""
        body = self._request("POST", "/db/v1/backup", json=request.to_dict(), _expected_status=200, _backup=True)
        try:
            result = ClusterBackupResponse.from_dict(body)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise AntflyResponseError("invalid cluster backup response", 200) from exc
        if result.backup_id != request.backup_id:
            raise AntflyResponseError("cluster backup ID mismatch. Reconcile the original backup before retrying", 200)
        return result

    def restore_table(self, table: str, request: RestoreRequest, *, idempotency_key: str | None = None) -> RestoreJob:
        """Optionally pin a portable table manifest or select a destination policy for a native restore."""
        policy = request.destination_primary_key_policy_id
        table_pin = request.table_manifest_sha256
        if not isinstance(policy, Unset) and (
            not isinstance(policy, str)
            or len(policy) != 32
            or policy == "0" * 32
            or any(c not in "0123456789abcdef" for c in policy)
        ):
            raise ValueError("invalid destination primary key policy ID")
        if not isinstance(table_pin, Unset):
            if not isinstance(table_pin, str) or re.fullmatch("[0-9a-f]{64}", table_pin) is None:
                raise ValueError("invalid table manifest SHA-256")
            if not isinstance(policy, Unset):
                raise ValueError("table manifest SHA-256 cannot be combined with a destination primary key policy ID")
        path = f"/db/v1/tables/{quote(table, safe='')}/restore"
        backup_id = request.backup_id
        job = self._start_restore(path, request, idempotency_key)
        if not isinstance(policy, Unset) or not isinstance(table_pin, Unset):
            _verify_pinned_restore(job, policy, table_pin, backup_id, idempotency_key)
        return job

    def restore_cluster(self, request: ClusterRestoreRequest, *, idempotency_key: str | None = None) -> RestoreJob:
        """Submit a restore job once. Reuse the same key after a lost response."""
        return self._start_restore("/db/v1/restore", request, idempotency_key)

    def _start_restore(self, path: str, request: RestoreRequest | ClusterRestoreRequest, key: str | None) -> RestoreJob:
        pin = request.table_manifest_sha256 if isinstance(request, RestoreRequest) else UNSET
        headers = {"Idempotency-Key": key} if key is not None else {}
        try:
            body = self._request("POST", path, json=request.to_dict(), headers=headers, _expected_status=202)
            job = self._restore_job(body, 202)
        except AntflyResponseError as exc:
            raise _restore_admission_error("invalid restore job response") from exc
        if job.table_manifest_sha256 != pin:
            raise _restore_admission_error("table manifest SHA-256 mismatch")
        return job

    def get_restore_progress(self, initial: RestoreJob) -> RestoreJob:
        """Poll once and check the result against the original accepted job."""
        accepted = copy(initial)
        _check_restore_progress(accepted)
        observed = self.get_restore_job(accepted.job_id)
        verify_restore_progress(accepted, observed)
        return observed

    def get_restore_job(self, job_id: str) -> RestoreJob:
        """Observe a durable restore job without resubmitting the restore."""
        body = self._request("GET", f"/db/v1/restore/jobs/{quote(job_id, safe='')}", _expected_status=200)
        job = self._restore_job(body, 200)
        if job.job_id != job_id:
            raise AntflyResponseError("restore job ID mismatch", 200)
        return job

    @staticmethod
    def _restore_job(body: object, status: int) -> RestoreJob:
        if not isinstance(body, dict):
            raise AntflyResponseError("invalid restore job response", status)
        try:
            job = RestoreJob.from_dict(body)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise AntflyResponseError("invalid restore job response", status) from exc
        if not _valid_restore_manifest(job):
            raise AntflyResponseError("invalid restore job manifest", status)
        return job

    def create_table(
        self,
        name: str,
        num_shards: int | None = None,
        indexes: dict[str, Any] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """
        Create a new table.

        Args:
            name: Name of the table
            num_shards: Number of shards for the table
            indexes: Index configurations
            schema: Table schema definition

        Returns:
            Created table object as a dictionary

        Raises:
            AntflyException: If table creation fails
        """
        body: dict[str, Any] = {}
        if num_shards is not None:
            body["num_shards"] = num_shards
        if indexes is not None:
            for index_name, config in indexes.items():
                try:
                    validate_create_index_request_relationships(config)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"invalid index {index_name!r}: {exc}") from exc
            body["indexes"] = indexes
        if schema is not None:
            body["schema"] = schema

        return self._request(
            "POST",
            f"/db/v1/tables/{quote(name, safe='')}",
            json=body,
        )

    def list_tables(self) -> list[dict[str, Any]]:
        """
        List all tables.

        Returns:
            List of table status objects

        Raises:
            AntflyException: If listing tables fails
        """
        return self._request("GET", "/db/v1/tables")

    def get_table(self, name: str) -> dict[str, Any]:
        """
        Get table details.

        Args:
            name: Name of the table

        Returns:
            Table status object as a dictionary

        Raises:
            AntflyException: If getting table fails
        """
        return self._request("GET", f"/db/v1/tables/{quote(name, safe='')}")

    def drop_table(self, name: str) -> None:
        """
        Drop a table.

        Args:
            name: Name of the table to drop

        Raises:
            AntflyException: If dropping table fails
        """
        self._request("DELETE", f"/db/v1/tables/{quote(name, safe='')}")

    def get_schema_validation_publication(
        self, table: str, token: str, *, database: str | None = None, namespace: str | None = None
    ) -> SchemaValidationStatus:
        """Observe an exact schema job without replaying DDL; a token grants no authorization."""
        if len(token) != 182 or any(not (c.isascii() and (c.isalnum() or c in "-_")) for c in token):
            raise ValueError("invalid schema validation token")
        if (database is None) != (namespace is None):
            raise ValueError("database and namespace must be supplied together")
        prefix = "/db/v1"
        if database is not None and namespace is not None:
            prefix += f"/databases/{quote(database, safe='')}/namespaces/{quote(namespace, safe='')}"
        result = self._request(
            "GET",
            f"{prefix}/tables/{quote(table, safe='')}/schema/publication",
            headers={"X-Antfly-Schema-Validation-Token": token},
            _max_response_bytes=16 << 10,
            _expected_status=200,
        )
        try:
            status = SchemaValidationStatus.from_dict(result)
        except (KeyError, TypeError, ValueError) as exc:
            raise AntflyException("invalid schema validation response") from exc
        if (
            status.schema_validation_token != token
            or not isinstance(status.state, SchemaValidationState)
            or type(status.active_schema_version) is not int
            or status.active_schema_version < 0
            or status.active_schema_version > 0xFFFFFFFF
            or (
                status.state is SchemaValidationState.SUCCEEDED
                and (
                    status.phase != "succeeded"
                    or type(status.owner_count) is not int
                    or not 1 <= status.owner_count <= 4096
                    or status.owner_count != status.ready
                    or status.owner_count != status.installed
                    or status.owner_count != status.released
                )
            )
        ):
            raise AntflyException("schema validation response identity or completion mismatch")
        return status

    def execute_sql(self, request: SQLRequest) -> SQLResponse:
        """Execute one bound SQL statement without retrying ambiguous mutations.

        Integer-typed result cells are decimal strings. Other JSON numbers retain
        Python's native integer precision. The response body is bounded to 16 MiB.
        """
        return self._sql_result(self._sql_request("POST", "/db/v1/sql", request.to_dict()))

    def poll_sql_notifications(
        self, connection_id: str, request: SQLNotificationPollRequest | None = None
    ) -> SQLNotificationPage:
        """Receive LISTEN events; acknowledge only a completely consumed prior page.

        Lost responses are replayable. This method never executes or retries SQL.
        Delivery waits until the connection's transaction has ended.
        """
        if (
            not isinstance(connection_id, str)
            or len(connection_id) != 32
            or any(char not in "0123456789abcdef" for char in connection_id)
        ):
            raise AntflyException("SQL connection ID must be 32 lowercase hexadecimal characters")
        value = request.to_dict() if request is not None else {}
        cursor = value.get("acknowledge")
        if cursor is not None and (
            not isinstance(cursor, str) or len(cursor) != 20 or any(char not in "0123456789abcdef" for char in cursor)
        ):
            raise AntflyException("Invalid SQL notification acknowledgement cursor")
        limit = value.get("limit", 128)
        if type(limit) is not int or not 1 <= limit <= 128:
            raise AntflyException("SQL notification limit must be between 1 and 128")
        body = self._sql_request(
            "POST", f"/db/v1/sql/connections/{connection_id}/notifications", value, max_response_bytes=1 << 20
        )
        events = body.get("notifications")
        page_cursor = body.get("cursor")
        if (
            not isinstance(events, list)
            or len(events) > limit
            or type(body.get("pending")) is not bool
            or (
                page_cursor is not None
                and (
                    not isinstance(page_cursor, str)
                    or len(page_cursor) != 20
                    or any(char not in "0123456789abcdef" for char in page_cursor)
                )
            )
            or (events and page_cursor is None)
        ):
            raise AntflyException("Invalid SQL notification page")
        size = 0
        for event in events:
            if (
                not isinstance(event, dict)
                or not isinstance(event.get("channel"), str)
                or not isinstance(event.get("payload"), str)
                or "\0" in event["channel"]
                or "\0" in event["payload"]
                or type(event.get("sender_pid")) is not int
                or not 1 <= event["sender_pid"] <= 2147483647
            ):
                raise AntflyException("Invalid SQL notification event")
            channel_bytes = len(event["channel"].encode("utf-8"))
            payload_bytes = len(event["payload"].encode("utf-8"))
            size += channel_bytes + payload_bytes
            if not 1 <= channel_bytes <= 63 or payload_bytes > 7999 or size > 65536:
                raise AntflyException("SQL notification page exceeds delivery bounds")
        return SQLNotificationPage.from_dict(body)

    def prepare_sql(self, request: SQLPrepareRequest) -> SQLPreparedResponse:
        """Create an owner-bound durable resource independent of transactions."""
        return SQLPreparedResponse.from_dict(self._sql_request("POST", "/db/v1/sql/prepared", request.to_dict()))

    def get_sql_catalog_operation(self, recovery_token: str) -> SQLCatalogOperationReceipt:
        """Observe a retained catalog outcome without resubmitting uncertain DDL."""
        if not isinstance(recovery_token, str) or not 1 <= len(recovery_token.encode("utf-8")) <= 8192:
            raise AntflyException("SQL recovery token must contain 1..8192 bytes")
        body = self._sql_request("POST", "/db/v1/sql/operations/status", {"recovery_token": recovery_token})
        try:
            receipt = _sql_catalog_receipt(body)
        except (KeyError, TypeError, ValueError) as error:
            raise AntflyException("Invalid SQL catalog receipt") from error
        if receipt.recovery_token != recovery_token:
            raise AntflyException("SQL catalog receipt does not match recovery token")
        return receipt

    def execute_prepared_sql(self, prepared_id: str, request: SQLPreparedExecutionRequest) -> SQLResponse:
        """Execute with fresh authorization, without replaying ambiguous mutations."""
        return self._sql_result(
            self._sql_request("POST", f"/db/v1/sql/prepared/{quote(prepared_id, safe='')}/execute", request.to_dict())
        )

    def close_prepared_sql(self, prepared_id: str, *, connection_id: str | None = None) -> None:
        """Close a resource; connection-bound resources require their connection ID."""
        if connection_id is not None and (
            not isinstance(connection_id, str)
            or len(connection_id) != 32
            or any(char not in "0123456789abcdefABCDEF" for char in connection_id)
        ):
            raise AntflyException("SQL connection ID must be 32 hexadecimal characters")
        self._sql_request(
            "DELETE", f"/db/v1/sql/prepared/{quote(prepared_id, safe='')}", None, connection_id=connection_id
        )

    def _sql_request(
        self,
        method: str,
        path: str,
        value: dict[str, Any] | None,
        *,
        connection_id: str | None = None,
        max_response_bytes: int = 16 << 20,
    ) -> dict[str, Any]:
        from .sql_transport import encode_sql_request

        def encode() -> bytes:
            try:
                return encode_sql_request(value) if value is not None else b""
            except (TypeError, ValueError) as error:
                raise AntflyException(f"Invalid SQL request: {error}") from error

        content: dict[str, Any] = {"_encode_content": encode} if self._bounded else {"content": encode()}
        return self._request(
            method,
            path,
            **content,
            headers={
                "Content-Type": "application/json",
                **({"X-Antfly-SQL-Connection-Id": connection_id} if connection_id is not None else {}),
            },
            follow_redirects=False,
            _expected_status=200,
            _max_response_bytes=max_response_bytes,
        )

    @staticmethod
    def _sql_result(body: dict[str, Any]) -> SQLResponse:
        if (
            not isinstance(body, dict)
            or not isinstance(body.get("rows"), list)
            or not isinstance(body.get("columns"), list)
        ):
            raise AntflyException("Invalid SQL response")
        if len(body["rows"]) > 4096:
            raise AntflyException("SQL response exceeds 4096 rows")
        if any(not isinstance(row, list) or len(row) != len(body["columns"]) for row in body["rows"]):
            raise AntflyException("SQL row width differs from column metadata")
        return SQLResponse.from_dict(body)

    def query(
        self,
        table: str,
        *,
        text: str | None = None,
        vector: list[float] | None = None,
        query: dict[str, Any] | None = None,
        retrievers: dict[str, Any] | None = None,
        fusion: dict[str, Any] | None = None,
        rerank: list[dict[str, Any]] | None = None,
        computed: dict[str, Any] | None = None,
        post_filter: dict[str, Any] | None = None,
        graph: GraphQueriesInput | None = None,
        execution: dict[str, Any] | None = None,
        full_text_search: dict[str, Any] | None = None,
        full_text_index: str | None = None,
        semantic_search: str | None = None,
        embedding_template: str | None = None,
        indexes: list[str] | None = None,
        hierarchy: dict[str, Any] | None = None,
        filter_prefix: str | None = None,
        filter_query: dict[str, Any] | None = None,
        exclusion_query: dict[str, Any] | None = None,
        aggregations: dict[str, Any] | None = None,
        embeddings: dict[str, Any] | None = None,
        search_effort: float | None = None,
        fields: list[str] | None = None,
        limit: int | None = None,
        offset: int | None = None,
        timeout_ms: int | None = None,
        order_by: list[dict[str, Any]] | None = None,
        search_after: list[Any] | None = None,
        search_before: list[Any] | None = None,
        remote_snapshot: str | None = None,
        distance_under: float | None = None,
        distance_over: float | None = None,
        index_distance_bounds: dict[str, dict[str, float]] | None = None,
        merge_config: dict[str, Any] | None = None,
        count: bool | None = None,
        profile: bool | None = None,
        reranker: dict[str, Any] | None = None,
        graph_queries: GraphQueriesInput | None = None,
        pruner: dict[str, Any] | None = None,
        join: dict[str, Any] | None = None,
        foreign_sources: dict[str, Any] | None = None,
    ) -> QueryResponses:
        """
        Query a table.

        Args:
            table: Table name
            text: Shorthand for one text retriever named ``text`` matching every
                text field. To scope a field, use ``retrievers``.
            vector: Shorthand for one semantic retriever named ``vector`` over the
                table's only embeddings index of its dimension. With ``text``, the
                two lists are fused. To name the index, use ``retrievers``.
            query: Canonical public query AST. With ``retrievers`` it decides
                membership only.
            retrievers: Named ranked sources (``text``, ``semantic``,
                ``graph_metric``); replaces the full-text and semantic fields.
            fusion: Fusion of retriever lists (``method``, ``k``, ``weights``
                keyed by retriever name); replaces ``merge_config``.
            rerank: Ordered rerank stages (``graph_metric``, ``model``,
                ``evaluate``); replaces ``reranker`` and ``graph_metric_rerank``.
            computed: Named computed values returned in ``_computed``.
            post_filter: Predicate over computed values applied after ranking.
            graph: Named graph operations; replaces ``graph_queries``.
            execution: Execution controls (``timeout_ms``, ``profile``,
                ``value_verification``).
            full_text_search: Deprecated v0.4 alias; use ``retrievers`` (``text``) or ``text``.
            full_text_index: Deprecated v0.4 alias; use a text retriever's ``index``.
            semantic_search: Deprecated v0.4 alias; use a ``semantic`` retriever.
            embedding_template: Deprecated v0.4 alias; use a semantic retriever's ``template``.
            indexes: Deprecated v0.4 alias; name each index in a ``semantic`` retriever.
            hierarchy: Select document hierarchy nodes, such as the units of a source document
            filter_prefix: Key prefix filter
            filter_query: Deprecated v0.4 alias; use ``query``.
            exclusion_query: Deprecated v0.4 alias; use ``query`` with ``bool.must_not``.
            aggregations: Aggregation requests keyed by aggregation name
            embeddings: Deprecated v0.4 alias; use a semantic retriever's ``vector`` or ``vector``.
            search_effort: Deprecated v0.4 alias; use a semantic retriever's ``effort``.
            fields: Source fields to include
            limit: Maximum number of hits
            offset: Offset for shallow pagination
            timeout_ms: Deprecated v0.4 alias; use ``execution`` (``timeout_ms``).
            order_by: Exact sort fields. Returned hit ``_sort`` values can be
                passed back through ``search_after`` or ``search_before``.
            search_after: Forward cursor tuple copied from the previous page's
                last hit ``_sort`` value.
            search_before: Backward cursor tuple copied from the current page's
                first hit ``_sort`` value.
            remote_snapshot: Replay the ordered response snapshot with its cursor.
            distance_under: Deprecated v0.4 alias; use a semantic retriever's ``max_distance``.
            distance_over: Deprecated v0.4 alias; use a semantic retriever's ``min_distance``.
            index_distance_bounds: Exclusive min_distance and/or max_distance by dense index.
                Omit global distance bounds when using this option.
            merge_config: Deprecated v0.4 alias; use ``fusion``.
            count: Return only total count when true
            profile: Deprecated v0.4 alias; use ``execution`` (``profile``).
            reranker: Deprecated v0.4 alias; use ``rerank`` (``model``).
            graph_queries: Deprecated v0.4 alias; use ``graph``. Accepts generated graph query
                models, ``GraphQueries``, or raw mappings.
            pruner: Result pruning configuration
            join: Join configuration
            foreign_sources: Query-time foreign source configuration

        Returns:
            Generated ``QueryResponses`` model.

        Raises:
            AntflyException: If the query fails.
        """
        if graph is not None and graph_queries is not None:
            raise ValueError("pass either graph or graph_queries, not both")
        encoded_graph = _serialize_graph_queries(graph) if graph is not None else None
        encoded_graph_queries = _serialize_graph_queries(graph_queries) if graph_queries is not None else None

        body: dict[str, Any] = {}

        query_fields = {
            "text": text,
            "vector": vector,
            "query": query,
            "retrievers": retrievers,
            "fusion": fusion,
            "rerank": rerank,
            "computed": computed,
            "post_filter": post_filter,
            "graph": encoded_graph,
            "execution": execution,
            "full_text_search": full_text_search,
            "full_text_index": full_text_index,
            "semantic_search": semantic_search,
            "embedding_template": embedding_template,
            "indexes": indexes,
            "hierarchy": hierarchy,
            "filter_prefix": filter_prefix,
            "filter_query": filter_query,
            "exclusion_query": exclusion_query,
            "aggregations": aggregations,
            "embeddings": embeddings,
            "search_effort": search_effort,
            "fields": fields,
            "limit": limit,
            "offset": offset,
            "timeout_ms": timeout_ms,
            "order_by": order_by,
            "search_after": search_after,
            "search_before": search_before,
            "remote_snapshot": remote_snapshot,
            "distance_under": distance_under,
            "distance_over": distance_over,
            "index_distance_bounds": index_distance_bounds,
            "merge_config": merge_config,
            "count": count,
            "profile": profile,
            "reranker": reranker,
            "graph_queries": encoded_graph_queries,
            "pruner": pruner,
            "join": join,
            "foreign_sources": foreign_sources,
        }
        for key, value in query_fields.items():
            if value is not None:
                body[key] = value

        response = self._request("POST", f"/db/v1/tables/{quote(table, safe='')}/query", json=body)
        expected_graph_queries = None
        if encoded_graph_queries is not None or encoded_graph is not None:
            graph_dialect = "canonical"
            expected_graph_operations = None
            expected_graph_queries = encoded_graph_queries if encoded_graph_queries is not None else encoded_graph
        else:
            graph_dialect = "none"
            # Absence of graph_queries means graph validation is disabled, not
            # that a graph result envelope with zero operations is required.
            expected_graph_operations = None
        return decode_query_responses(
            response,
            graph_dialect=graph_dialect,
            expected_graph_operations=expected_graph_operations,
            expected_graph_queries=expected_graph_queries,
            query_table=table,
        )

    @staticmethod
    def _lookup_path(table: str, key: str, database: str | None, namespace: str | None) -> str:
        prefix = "/db/v1"
        if database is not None or namespace is not None:
            if not database or not namespace:
                raise ValueError("database and namespace must be supplied together")
            prefix += f"/databases/{quote(database, safe='')}/namespaces/{quote(namespace, safe='')}"
        return f"{prefix}/tables/{quote(table, safe='')}/documents/{quote(key, safe='')}"

    @staticmethod
    def _lookup_params(
        fields: list[str] | None, decrypt: bool, filter_query: dict[str, Any] | None = None
    ) -> dict[str, str]:
        if not isinstance(decrypt, bool):
            raise TypeError("decrypt must be a boolean")
        params = {"consistency": "read_index"}
        if decrypt:
            params["decrypt"] = "true"
        if fields is not None:
            if (decrypt or filter_query is not None) and (
                not isinstance(fields, list) or not fields or any(not field.strip() or "," in field for field in fields)
            ):
                raise ValueError("managed lookups require one nonempty path per field")
            params["fields"] = ",".join(fields)
        if filter_query is not None:
            if not isinstance(filter_query, dict):
                raise TypeError("filter_query must be a JSON object")
            params["filter_query"] = json.dumps(
                filter_query, separators=(",", ":"), ensure_ascii=False, allow_nan=False
            )
        return params

    def get(
        self,
        table: str,
        key: str,
        *,
        fields: list[str] | None = None,
        decrypt: bool = False,
        filter_query: dict[str, Any] | None = None,
        database: str | None = None,
        namespace: str | None = None,
    ) -> dict[str, Any]:
        """
        Get a single record by key.

        Args:
            table: Table name
            key: Record key
            fields: Optional projection with one path per list entry.
            decrypt: Request authorized protected fields on managed document tables.
                Omitting fields requests every protected field allowed by your roles.
            filter_query: Exact terms on public fields of a managed document.
                A nonmatch raises AntflyNotFoundError.
            database: Explicit database. Requires namespace.
            namespace: Explicit namespace. Requires database.

        Returns:
            Record data

        Raises:
            AntflyException: If lookup fails
        """
        return self._request(
            "GET",
            self._lookup_path(table, key, database, namespace),
            params=self._lookup_params(fields, decrypt, filter_query),
        )

    def get_with_version(
        self,
        table: str,
        key: str,
        *,
        fields: list[str] | None = None,
        decrypt: bool = False,
        filter_query: dict[str, Any] | None = None,
        database: str | None = None,
        namespace: str | None = None,
    ) -> tuple[dict[str, Any], str]:
        """Use the same filter and scope as get and return the exact OCC version token."""
        headers: dict[str, str] = {}
        body = self._request(
            "GET",
            self._lookup_path(table, key, database, namespace),
            params=self._lookup_params(fields, decrypt, filter_query),
            _response_headers=headers,
        )
        version = headers.get("x-antfly-version")
        if version is None:
            raise AntflyException("lookup response omitted X-Antfly-Version; cannot safely mutate with OCC")
        return body, version

    def list_artifact_enrichments(self, table: str) -> dict[str, Any]:
        """
        List table-level generated artifact enrichments.

        Args:
            table: Table name

        Returns:
            Artifact enrichment list response

        Raises:
            AntflyException: If listing artifact enrichments fails
        """
        return self._request("GET", f"/db/v1/tables/{quote(table, safe='')}/artifacts")

    def put_artifact_enrichment(
        self,
        table: str,
        artifact: str,
        config: dict[str, Any],
    ) -> dict[str, Any]:
        """
        Register or replace a table-level generated artifact enrichment.

        Args:
            table: Table name
            artifact: Artifact enrichment name
            config: Enrichment configuration

        Returns:
            API response body

        Raises:
            AntflyException: If storing the artifact enrichment fails
        """
        return self._request(
            "PUT",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/enrichment",
            json=config,
        )

    def replace_artifact_model(self, table: str, artifact: str, request: dict[str, Any]) -> dict[str, Any]:
        """Replace an artifact model binding and return the queued job or an empty mapping.

        Omit reprocess to keep existing publications. Advance a returned job explicitly.
        """
        status, body = self._request(
            "PATCH",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/enrichment",
            json=request,
            _include_status=True,
            _max_response_bytes=ARTIFACT_MODEL_MAX_RESPONSE_BYTES,
            _max_error_response_bytes=ARTIFACT_MODEL_MAX_RESPONSE_BYTES,
            follow_redirects=False,
        )
        return artifact_model_reply(status, body)

    def delete_artifact_enrichment(self, table: str, artifact: str) -> dict[str, Any]:
        """
        Delete a table-level generated artifact enrichment.

        Args:
            table: Table name
            artifact: Artifact enrichment name

        Returns:
            API response body

        Raises:
            AntflyException: If deleting the artifact enrichment fails
        """
        return self._request(
            "DELETE",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/enrichment",
        )

    def document_units(
        self,
        table: str,
        document: str,
        *,
        artifact: str,
        fields: list[str] | None = None,
        page_size: int = 32,
        wait_timeout: float | None = None,
        after_generation: int | None = None,
        expected_source_url: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        """Yield one extraction artifact's unit sources in hierarchy order.

        With wait_timeout (seconds), wait for a converged publication before
        browsing. Set after_generation when replacing a source to wait for a
        strictly newer generation. For an immutable source URL (including data
        URIs), expected_source_url accepts an already published copy of the
        same input. Without wait_timeout the readiness check is immediate. A stale
        cursor raises the server error so callers can discard a partial traversal
        and retry from the beginning.
        """
        if not artifact or page_size < 1:
            raise ValueError("artifact must be nonempty and page_size must be positive")
        if wait_timeout is not None and (not math.isfinite(wait_timeout) or wait_timeout < 0):
            raise ValueError("wait_timeout must be finite and nonnegative")
        if after_generation is not None and after_generation < 0:
            raise ValueError("after_generation must be nonnegative")
        if expected_source_url == "":
            raise ValueError("expected_source_url must be nonempty")
        generation = None
        if wait_timeout is not None or after_generation is not None or expected_source_url is not None:
            deadline = time.monotonic() + (wait_timeout or 0)
            while True:
                try:
                    manifest = self.get_document_artifact(table, document, artifact, detail="summary")
                except AntflyNotFoundError:
                    manifest = {}
                same_source = expected_source_url is None or manifest.get("source_url") == expected_source_url
                if same_source and manifest.get("generation", 0) > (after_generation or 0):
                    if manifest.get("last_error_code"):
                        raise AntflyException(f"{artifact} extraction failed: {manifest['last_error_code']}")
                    if manifest.get("merge_status") == "converged":
                        generation = manifest["generation"]
                        break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(f"Timed out waiting for {table}/{document} artifact {artifact!r}")
                time.sleep(min(remaining, 0.2))

        projection = (
            fields
            if fields is not None
            else [
                "unit_id",
                "unit_type",
                "source_path",
                "text",
                "tables",
                "blocks",
                "findings",
                "extraction_status",
            ]
        )
        cursor = None
        while True:
            result = self.query(
                table,
                hierarchy={"children": {"parent": {"level": "source", "id": document}, "level": "unit"}},
                fields=projection,
                order_by=[{"field": "_hierarchy.position"}],
                search_after=cursor,
                limit=page_size,
            ).to_dict()["responses"][0]
            if result.get("status") != 200:
                raise AntflyResponseError(f"Document unit query failed: {result}")
            # The first query acquires the source-fenced cursor. Check the
            # manifest across that query before exposing any part of its snapshot.
            if expected_source_url is not None and cursor is None:
                current = self.get_document_artifact(table, document, artifact, detail="summary")
                if current.get("source_url") != expected_source_url or current.get("generation") != generation:
                    raise AntflyResponseError("Source changed while opening document units")
            hits = result["hits"]["hits"]
            for hit in hits:
                if hit["hierarchy"]["artifact"]["name"] == artifact:
                    yield hit.get("_source", {})
            if len(hits) < page_size:
                return
            next_cursor = hits[-1].get("_sort")
            if not next_cursor or next_cursor == cursor:
                raise AntflyResponseError("Document unit query returned an invalid continuation cursor")
            cursor = next_cursor

    def list_document_artifacts(
        self,
        table: str,
        key: str,
        detail: str = "summary",
    ) -> dict[str, Any]:
        """
        List generated artifact manifests attached to a document.

        Args:
            table: Table name
            key: Document key
            detail: Response detail level, ``summary`` or ``raw``

        Returns:
            Document artifact manifest list

        Raises:
            AntflyException: If listing document artifacts fails
        """
        return self._request(
            "GET",
            f"/db/v1/tables/{quote(table, safe='')}/documents/{quote(key, safe='')}/artifacts",
            params={"detail": detail},
        )

    def get_document_artifact(
        self,
        table: str,
        key: str,
        artifact: str,
        detail: str = "raw",
    ) -> dict[str, Any]:
        """
        Get a generated artifact manifest attached to a document.

        Args:
            table: Table name
            key: Document key
            artifact: Artifact name
            detail: Response detail level, ``summary`` or ``raw``

        Returns:
            Document artifact manifest

        Raises:
            AntflyException: If getting the document artifact fails
        """
        return self._request(
            "GET",
            f"/db/v1/tables/{quote(table, safe='')}/documents/{quote(key, safe='')}/artifacts/{quote(artifact, safe='')}",
            params={"detail": detail},
        )

    def reprocess_document_artifact(self, table: str, key: str, artifact: str) -> dict[str, Any]:
        """
        Reprocess one generated artifact for one document.

        Args:
            table: Table name
            key: Document key
            artifact: Artifact name

        Returns:
            Reprocess response

        Raises:
            AntflyException: If reprocessing fails
        """
        return self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/documents/{quote(key, safe='')}/artifacts/{quote(artifact, safe='')}/reprocess",
        )

    def reprocess_artifact_range(
        self,
        table: str,
        artifact: str,
        request: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """
        Run one bounded table-wide reprocess pass for an artifact.

        Args:
            table: Table name
            artifact: Artifact name
            request: Optional reprocess request body

        Returns:
            Reprocess response

        Raises:
            AntflyException: If reprocessing fails
        """
        return self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/reprocess",
            json=request or {},
        )

    def start_artifact_reprocess_job(
        self,
        table: str,
        artifact: str,
        request: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """
        Start a durable table-wide artifact reprocess job.

        Args:
            table: Table name
            artifact: Artifact name
            request: Optional job start request body

        Returns:
            Reprocess job state

        Raises:
            AntflyException: If starting the job fails
        """
        return self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/reprocess-jobs",
            json=request or {},
        )

    def get_artifact_reprocess_job(self, table: str, artifact: str, job_id: str) -> dict[str, Any]:
        """
        Get a durable artifact reprocess job.

        Args:
            table: Table name
            artifact: Artifact name
            job_id: Job identifier

        Returns:
            Reprocess job state

        Raises:
            AntflyException: If loading the job fails
        """
        return self._request(
            "GET",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/reprocess-jobs/{quote(job_id, safe='')}",
        )

    def advance_artifact_reprocess_job(self, table: str, artifact: str, job_id: str) -> dict[str, Any]:
        """
        Advance a durable artifact reprocess job.

        Args:
            table: Table name
            artifact: Artifact name
            job_id: Job identifier

        Returns:
            Reprocess job state

        Raises:
            AntflyException: If advancing the job fails
        """
        return self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/reprocess-jobs/{quote(job_id, safe='')}/advance",
        )

    def cancel_artifact_reprocess_job(self, table: str, artifact: str, job_id: str) -> dict[str, Any]:
        """
        Cancel a durable artifact reprocess job.

        Args:
            table: Table name
            artifact: Artifact name
            job_id: Job identifier

        Returns:
            Reprocess job state

        Raises:
            AntflyException: If canceling the job fails
        """
        return self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/artifacts/{quote(artifact, safe='')}/reprocess-jobs/{quote(job_id, safe='')}/cancel",
        )

    def batch(
        self,
        table: str,
        inserts: dict[str, dict[str, Any]] | None = None,
        deletes: list[str] | None = None,
        *,
        sync_level: str | SyncLevel | None = None,
        commit_requires: str | CommitRequires | None = None,
        transforms: list[Mapping[str, Any]] | None = None,
    ) -> BatchResponse:
        """
        Perform batch operations on a table without retrying ambiguous mutations.

        Args:
            table: Table name
            inserts: Dictionary of key-value pairs to insert
            deletes: List of keys to delete
            sync_level: Requested durable/index visibility boundary.
            commit_requires: Required precommit work; unsupported engines reject it.
            transforms: Atomic document transformations, including upserts.

        Returns:
            Typed durable outcome; inspect status before replaying mutations.

        Raises:
            AntflyException: If batch operation fails
        """
        batch_inserts = BatchRequestInserts.from_dict(inserts) if inserts is not None else UNSET
        request = BatchRequest(
            inserts=batch_inserts,
            deletes=deletes or [],
            sync_level=SyncLevel(sync_level) if sync_level is not None else UNSET,
            commit_requires=CommitRequires(commit_requires) if commit_requires is not None else UNSET,
            transforms=[Transform.from_dict(item) for item in transforms] if transforms is not None else UNSET,
        )

        result = self._request(
            "POST",
            f"/db/v1/tables/{quote(table, safe='')}/batch",
            _encode_content=lambda: self._encode_write_request("Batch", request.to_dict()),
            headers={"Content-Type": "application/json"},
        )

        try:
            if not isinstance(result, dict) or not isinstance(result.get("status"), str):
                raise ValueError("batch response requires a durable status")
            return BatchResponse.from_dict(result)
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            raise AntflyResponseError("batch returned an unusable mutation outcome") from exc

    def request(self, method: str, path: str, **kwargs: Any) -> Any:
        """Call an Antfly API using authenticated, bounded JSON transport.

        Paths are relative to the server origin and must address a public Antfly
        API. This method never retries writes or follows redirects implicitly.
        """
        if not path.startswith(("/db/v1/", "/ai/v1/")) or "://" in path:
            raise ValueError("path must address /db/v1/ or /ai/v1/")
        kwargs.setdefault("follow_redirects", False)
        return self._request(method, path, **kwargs)

    def embed(self, request: Mapping[str, Any]) -> dict[str, Any]:
        """Create dense or sparse embeddings; preserve per-input outcomes."""
        return self.request("POST", "/ai/v1/embeddings", json=dict(request))

    def rerank(self, request: Mapping[str, Any]) -> dict[str, Any]:
        """Return relevance scores in input order (not sorted documents)."""
        return self.request("POST", "/ai/v1/rerank", json=dict(request))

    def models(self) -> dict[str, Any]:
        """Discover installed inference models and their capabilities."""
        return self.request("GET", "/ai/v1/models")
