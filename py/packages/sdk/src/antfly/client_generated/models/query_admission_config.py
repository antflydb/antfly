from __future__ import annotations

from collections.abc import Mapping
from typing import Any, TypeVar

from attrs import define as _attrs_define

from ..types import UNSET, Unset

T = TypeVar("T", bound="QueryAdmissionConfig")


@_attrs_define
class QueryAdmissionConfig:
    """
    Attributes:
        max_concurrent_requests (int | Unset): Maximum concurrent query, search, and retrieval requests in this
            process. The default is 32. The budget is shared by REST, MCP,
            retrieval-agent, A2A, and direct API-kernel execution. Full-text,
            vector, hybrid, graph, aggregation, federated searches, and document
            scans consume it. Point lookups and operational/control-plane reads
            remain outside it. Excess HTTP work is rejected immediately with
            HTTP 429 and Retry-After: 1; asynchronous protocols use their native failure
            response. Excess work is not queued. Set to 0 to disable query
            admission. This budget is independent of transport safeguards,
            write admission, and
            resources.inference.admission.max_concurrent_requests.
             Default: 32. Example: 32.
        max_concurrent_generations (int | Unset): Maximum active agent model calls per API server. Omitting this or
            setting it to zero selects four calls per available CPU, bounded
            by the outbound worker budget.
            Set a lower value for a constrained upstream. Provider rate limits
            and the overall query admission budget still apply.
        max_queued_generations (int | Unset): Maximum additional agent model calls waiting for a generation slot.
            Omit to cover the remaining query budget, with at least one wave
            of active calls. Zero disables waiting. Queue time counts against
            the original deadline. Unsent overflow returns retryable HTTP 503
            with Retry-After before response streaming starts.
    """

    max_concurrent_requests: int | Unset = 32
    max_concurrent_generations: int | Unset = UNSET
    max_queued_generations: int | Unset = UNSET

    def to_dict(self) -> dict[str, Any]:
        max_concurrent_requests = self.max_concurrent_requests

        max_concurrent_generations = self.max_concurrent_generations

        max_queued_generations = self.max_queued_generations

        field_dict: dict[str, Any] = {}

        field_dict.update({})
        if max_concurrent_requests is not UNSET:
            field_dict["max_concurrent_requests"] = max_concurrent_requests
        if max_concurrent_generations is not UNSET:
            field_dict["max_concurrent_generations"] = max_concurrent_generations
        if max_queued_generations is not UNSET:
            field_dict["max_queued_generations"] = max_queued_generations

        return field_dict

    @classmethod
    def from_dict(cls: type[T], src_dict: Mapping[str, Any]) -> T:
        d = dict(src_dict)
        max_concurrent_requests = d.pop("max_concurrent_requests", UNSET)

        max_concurrent_generations = d.pop("max_concurrent_generations", UNSET)

        max_queued_generations = d.pop("max_queued_generations", UNSET)

        query_admission_config = cls(
            max_concurrent_requests=max_concurrent_requests,
            max_concurrent_generations=max_concurrent_generations,
            max_queued_generations=max_queued_generations,
        )

        return query_admission_config
