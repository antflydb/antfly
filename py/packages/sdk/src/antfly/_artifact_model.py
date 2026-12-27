# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0

"""Status-specific acknowledgements shared by generated and public clients."""

from typing import Any

from .exceptions import AntflyResponseError

# A newly queued replay has no accumulated history or shard cursors.
ARTIFACT_MODEL_MAX_RESPONSE_BYTES = 1 << 20


def artifact_model_reply(status: int, body: Any) -> dict[str, Any]:
    if status == 200 and body == {}:
        return {}
    if status == 202 and isinstance(body, dict):
        job_id = body.get("job_id")
        if type(job_id) is int and 0 < job_id < 1 << 64:
            return body
    raise AntflyResponseError("Expected an empty acknowledgement or an artifact reprocess job with a valid ID", status)
