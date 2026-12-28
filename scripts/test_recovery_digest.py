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
import tracemalloc

import pytest

from recovery import drills, rolling
from managed_restore_worker import recovery_json_sha256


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
    reference = expected(value)
    for digest in (drills.document_digest, recovery_json_sha256, rolling.digest):
        assert digest(value) == reference


@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -float("inf")])
def test_digest_rejects_non_json_numbers(invalid):
    with pytest.raises(ValueError):
        drills.document_digest({"rows": [1, invalid]})


def expected(value):
    encoded = json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(encoded.encode("ascii")).hexdigest()


def test_receipt_hash_matches_existing_encoder_across_escape_boundaries():
    field = ("x" * 16383 + "\ud83d\ude00" + '\x00\r\n\t"\\🎨é\udfff') * 4
    repeated = [field, {}, [], True, False, None, -0.0, 1e-50, 2**99]
    for value in (
        field,
        {field: repeated, "z": (repeated, repeated), "a": {}},
        {None: field},
        {False: 0, 1.5: "value", 42: None},
    ):
        assert drills.document_digest(value) == expected(value)


def test_receipt_hash_rejects_invalid_evidence():
    cycle = []
    cycle.append({"loop": cycle})
    for value in (cycle, [float("inf")], {float("nan"): "bad"}, float("-inf")):
        with pytest.raises(ValueError):
            drills.document_digest(value)
    for value in ({(1, 2): []}, {1: 1, "a": 2}, b"bytes"):
        with pytest.raises(TypeError):
            drills.document_digest(value)


def test_receipt_hash_bounds_escaping_for_large_keys_and_fields():
    text = "🎨" * (512 * 1024)
    value = {text: [text]}
    reference = expected(value)
    if tracemalloc.is_tracing():
        pytest.skip("requires isolated allocation measurement")
    tracemalloc.start()
    try:
        assert drills.document_digest(value) == reference
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert peak < 1024 * 1024
