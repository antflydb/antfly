# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Public batch admission receipts used by local recovery drills."""

import json

from .evidence import unique_fields


def precommit_retry_delay(status, raw):
    """Return seconds only for an explicit, unambiguous non-commit response."""
    if status != 503 or not isinstance(raw, (bytes, str)) or len(raw) > 4096:
        return None
    try:
        payload = json.loads(raw, object_pairs_hook=unique_fields)
    except (ValueError, RecursionError):
        return None
    if not isinstance(payload, dict) or payload.keys() - {
        "code",
        "error",
        "status",
        "message",
        "retryable",
        "retry_after_ms",
    }:
        return None
    code = payload.get("code")
    if (
        code
        not in (
            "transaction_precommit_read_unavailable",
            "transaction_precommit_aborted",
            "constraint_activation_pending",
        )
        or payload.get("retryable") is not True
        or payload.get("error", code) != code
        or not isinstance(payload.get("message", ""), str)
    ):
        return None
    outcome = payload.get("status")
    if outcome is not None and not (
        code == "transaction_precommit_aborted" and outcome == "aborted"
    ):
        return None
    delay_ms = payload.get("retry_after_ms", 1000)
    if type(delay_ms) is not int or not 0 <= delay_ms <= 0xFFFFFFFF:
        return None
    return max(0.1, delay_ms / 1000)
