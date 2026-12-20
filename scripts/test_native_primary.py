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

import pytest

from recovery.native_primary import native_primary_probes, verify_primary_restore


@pytest.fixture
def probe():
    return {
        "destination_key": "new",
        "document_sha256": "ab" * 32,
        "voters": ["a", "b"],
    }


@pytest.fixture
def proof(probe):
    return {
        **probe,
        "job_id": "123",
        "source_groups": [2, 1],
        "destination_group": 1,
        "voters": [
            {
                "voter": name,
                "before_process": "old-" + name,
                "after_process": "new-" + name,
                "envelope_sha256": name * 64,
                "wrapping_key_id": "new",
                "document_sha256": probe["document_sha256"],
            }
            for name in reversed(probe["voters"])
        ],
    }


def test_scopes_and_cold_restart(proof, probe):
    assert native_primary_probes({}) == {}
    pins = native_primary_probes(
        {
            "native_primary_probes": {
                scope: {"saved": probe} for scope in ("east", "west")
            }
        }
    )
    assert set(pins) == {("east", "saved"), ("west", "saved")}
    assert verify_primary_restore(proof, pins["east", "saved"], iter([1, 2])) == {
        "job_id": "123",
        "source_groups": [1, 2],
        "destination_group": 1,
        "verified_voter_count": 2,
    }


@pytest.mark.parametrize(
    "scopes",
    [
        None,
        [],
        {},
        {" ": {}},
        {"west": {}},
        {"west": {" ": None}},
        {"west": {"saved": None}},
    ],
)
def test_invalid_scopes(scopes):
    with pytest.raises(ValueError):
        native_primary_probes({"native_primary_probes": scopes})


@pytest.mark.parametrize(
    "bad",
    [
        {"destination_key": " "},
        {"document_sha256": "AA" * 32},
        {"document_sha256": "0" * 64},
        {"voters": []},
        {"voters": "a"},
        {"voters": ["a", "a"]},
        {"voters": ["a", None]},
        {"unused": True},
    ],
)
def test_invalid_probe(probe, bad):
    with pytest.raises(ValueError):
        native_primary_probes(
            {"native_primary_probes": {"east": {"saved": dict(probe, **bad)}}}
        )


@pytest.mark.parametrize(
    "bad",
    [
        {"source_groups": []},
        {"source_groups": [2]},
        {"source_groups": [2, 1, 1]},
        {"source_groups": [2, True]},
        {"source_groups": [2, 1, 3]},
        {"source_groups": "12"},
        {"job_id": "0"},
        {"job_id": "01"},
        {"job_id": str(2**63)},
        {"job_id": 1},
        {"job_id": "-1"},
        {"destination_group": False},
        {"destination_group": 0},
        {"destination_group": 2**64},
        {"destination_key": "old"},
        {"document_sha256": "cd" * 32},
        {"voters": []},
        {"voters": [None, None]},
        {"unexpected": True},
    ],
)
def test_invalid_restore(proof, probe, bad):
    with pytest.raises(ValueError):
        verify_primary_restore(dict(proof, **bad), probe, [1, 2])


@pytest.mark.parametrize(
    "bad",
    [
        {"voter": "a"},
        {"voter": "unknown"},
        {"voter": []},
        {"before_process": "old-a"},
        {"after_process": "new-a"},
        {"after_process": "old-a"},
        {"after_process": "old-b"},
        {"before_process": None},
        {"after_process": " "},
        {"envelope_sha256": "bad"},
        {"envelope_sha256": "00" * 32},
        {"document_sha256": "aa" * 32},
        {"wrapping_key_id": "old"},
        {"unexpected": True},
    ],
)
def test_invalid_voter(proof, probe, bad):
    proof["voters"][0].update(bad)
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])


@pytest.mark.parametrize(
    "groups", [None, [], bytes([1, 2]), [1], [1, 2, 2], [1, True], [1, 2**64]]
)
def test_audit_groups_must_agree(proof, probe, groups):
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, groups)
