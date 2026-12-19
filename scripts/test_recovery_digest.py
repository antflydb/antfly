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

"""Keep recovery probes and rolling receipts compatible with persisted pins."""

import hashlib
import json

import pytest

from recovery import drills, rolling
from verify_retained_backup_keys import recovery_json_sha256


@pytest.mark.parametrize(
    "value",
    [
        {},
        {"z": [False, None, 2, -0.0, 1e-15], "a": {"🦋": 'a\n"\\\0', "α": True}},
        {"note": "abc𝄞" * 100_000, "tail": "ø"},
        [{"key": i, "value": "a" * 512} for i in range(1000)],
    ],
    ids=["empty", "nested", "large-string", "many-rows"],
)
def test_digest_matches_persisted_json(value):
    encoded = json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=True, allow_nan=False
    ).encode()
    expected = hashlib.sha256(encoded).hexdigest()
    for digest in (drills.document_digest, recovery_json_sha256, rolling.digest):
        assert digest(value) == expected


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -float("inf")])
def test_digest_rejects_non_json_numbers(invalid):
    with pytest.raises(ValueError):
        drills.document_digest({"rows": [1, invalid]})
