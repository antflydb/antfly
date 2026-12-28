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

import hashlib

import pytest

from recovery.native_primary import (
    group_inventory,
    native_primary_probes,
    rows_digest,
    verify_primary_restore,
)


@pytest.fixture
def probe():
    digest = hashlib.sha256(
        b"antfly/native-primary-rows/v1\x00"
        + bytes.fromhex("0000000000000101" + "ab" * 32)
        + bytes(8)
        + hashlib.sha256(b"antfly/native-primary-group/v1\x00").digest()
    ).hexdigest()
    return {
        "destination_key": "new",
        "row_count": 257,
        "rows_sha256": digest,
        "successor_rows_sha256": rows_digest(
            [
                dict(row_count=258, rows_sha256="33" * 32),
                dict(row_count=1, rows_sha256="11" * 32),
            ]
        ),
        "voter_rosters": [["a", "b"], ["a", "b"]],
    }


@pytest.fixture
def proof(probe):
    return {
        "job_id": "123",
        "source_groups": [2, 1],
        "destination_key": "new",
        "row_count": 257,
        "rows_sha256": probe["rows_sha256"],
        "destination_groups": [
            {
                "group_id": group,
                "successor_sha256": str(group) * 64,
                "row_count": count,
                "rows_sha256": digest,
                "voters": [
                    {
                        "voter": name,
                        "before_process": "old-" + name,
                        "after_process": "new-" + name,
                        "successor_process": "final-" + name,
                        "successor_envelope_sha256": f"{group}{name}" * 32,
                        "written_count": count + 1,
                        "successor_count": count + 1,
                        "written_sha256": str(group) * 64,
                        "successor_sha256": str(group) * 64,
                        "envelope_sha256": f"{group}{name}" * 32,
                        "reopened_envelope_sha256": f"{group}{name}" * 32,
                        "wrapping_key_id": "new",
                        "before_sha256": digest,
                        "after_sha256": digest,
                        "before_count": count,
                        "after_count": count,
                    }
                    for name in names
                ],
            }
            for group, count, digest, names in (
                (3, 257, "ab" * 32, "ba"),
                (1, 0, group_inventory([])["rows_sha256"], "ab"),
            )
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
        "destination_groups": [3, 1],
        "row_count": 257,
        "verified_voter_count": 2,
        "verified_write_count": 2,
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
        {"successor_rows_sha256": "0" * 64},
        {"rows_sha256": "AA" * 32},
        {"rows_sha256": "0" * 64},
        {"row_count": True},
        {"row_count": 2**64},
        {"row_count": -1},
        {"voters": []},
        {"voters": "a"},
        {"voter_rosters": [["a", "a"]]},
        {"voter_rosters": []},
        {"voter_rosters": [[]]},
        {"voter_rosters": "a"},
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
        {"destination_groups": None},
        {"destination_groups": []},
        {"destination_groups": [None]},
        {"destination_key": "old"},
        {"rows_sha256": "cd" * 32},
        {"row_count": True},
        {"row_count": 2**64},
        {"row_count": -1},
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
        {"successor_process": "new-b"},
        {"successor_process": "old-a"},
        {"successor_process": "final-a"},
        {"successor_envelope_sha256": "ff" * 32},
        {"written_count": 257},
        {"successor_count": 257},
        {"written_sha256": "ab" * 32},
        {"successor_sha256": "ab" * 32},
        {"after_process": "old-b"},
        {"before_process": None},
        {"after_process": " "},
        {"envelope_sha256": "bad"},
        {"envelope_sha256": "00" * 32},
        {"before_sha256": "aa" * 32},
        {"after_sha256": "aa" * 32},
        {"before_count": 258},
        {"after_count": 256},
        {"wrapping_key_id": "old"},
        {"unexpected": True},
    ],
)
def test_invalid_voter(proof, probe, bad):
    proof["destination_groups"][0]["voters"][0].update(bad)
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])


@pytest.mark.parametrize(
    "groups", [None, [], bytes([1, 2]), [1], [1, 2, 2], [1, True], [1, 2**64]]
)
def test_audit_groups_must_agree(proof, probe, groups):
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, groups)


@pytest.mark.parametrize(
    "bad",
    [
        {"group_id": False},
        {"group_id": 0},
        {"group_id": 2**64},
        {"group_id": 3},
        {"rows_sha256": "ab" * 32},
        {"row_count": False},
        {"row_count": 1},
        {"voters": []},
        {"voters": [None, None]},
        {"voters": None},
        {"unexpected": 1},
    ],
)
def test_invalid_group(proof, probe, bad):
    proof["destination_groups"][1].update(bad)
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])


@pytest.mark.parametrize(
    "bad",
    [
        {"before_process": "other"},
        {"after_process": "other"},
        {"before_process": "old-b", "after_process": "new-b"},
        {"envelope_sha256": "3b" * 32, "reopened_envelope_sha256": "3b" * 32},
        {"reopened_envelope_sha256": "ab" * 32},
        {"before_count": False},
        {"after_count": 0.0},
        {"written_count": True},
        {"successor_count": 1.0},
        {"successor_process": "other"},
    ],
)
def test_cross_group_observations(proof, probe, bad):
    proof["destination_groups"][1]["voters"][0].update(bad)
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])


def test_total_must_match_even_when_pinned(proof, probe):
    probe["row_count"] = proof["row_count"] = 258
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])


def test_group_order_and_empty_table(proof, probe):
    groups = proof["destination_groups"]
    assert rows_digest(groups) == probe["rows_sha256"]
    groups.reverse()
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])
    groups.pop()
    probe["voter_rosters"].pop()
    proof["rows_sha256"] = probe["rows_sha256"] = rows_digest(groups)
    proof["row_count"] = probe["row_count"] = 0
    probe["successor_rows_sha256"] = rows_digest(
        [dict(row_count=1, rows_sha256="11" * 32)]
    )
    assert verify_primary_restore(proof, probe, [1, 2])["row_count"] == 0


@pytest.mark.parametrize("counts", [[], [True], [-1], [2**64], [2**64 - 1, 1]])
def test_digest_rejects_invalid_totals(counts):
    with pytest.raises(ValueError):
        rows_digest([dict(row_count=n, rows_sha256="ab" * 32) for n in counts])


def test_ordered_row_inventory():
    rows = [("a", {"b": 2, "a": "é"}), ("z", {"nested": [None, True]})]
    expected = hashlib.sha256(b"antfly/native-primary-group/v1\x00")
    for field in [b"a", '{"a":"é","b":2}'.encode(), b"z", b'{"nested":[null,true]}']:
        expected.update(len(field).to_bytes(8, "big"))
        expected.update(field)
    actual = group_inventory(iter(rows))
    assert actual == {"row_count": 2, "rows_sha256": expected.hexdigest()}
    assert group_inventory([("a", {"a": "é", "b": 2}), rows[1]]) == actual
    assert group_inventory([("b", rows[0][1]), rows[1]]) != actual
    assert group_inventory([rows[0], ("z", {"nested": [None, False]})]) != actual
    assert group_inventory([])["row_count"] == 0


@pytest.mark.parametrize(
    "rows",
    [
        [("b", {}), ("a", {})],
        [("a", {}), ("a", {})],
        [("", {})],
        [(None, {})],
        [("a", None)],
        [("a", {"invalid": float("nan")})],
    ],
)
def test_group_inventory_rejects_invalid_rows(rows):
    with pytest.raises(ValueError):
        group_inventory(rows)


def test_distinct_voter_sets_share_one_cold_restart(probe, proof):
    # Only voter b hosts both ranges.
    probe["voter_rosters"][1] = ["b", "c"]
    replacement = proof["destination_groups"][1]["voters"][0]
    replacement.update(
        voter="c",
        before_process="old-c",
        after_process="new-c",
        successor_process="final-c",
    )
    assert verify_primary_restore(proof, probe, [1, 2])["verified_voter_count"] == 3
    replacement["after_process"] = "old-a"
    with pytest.raises(ValueError, match="reused"):
        verify_primary_restore(proof, probe, [1, 2])


def test_approved_range_roster_cannot_be_omitted(probe, proof):
    probe["voter_rosters"].append(["c"])
    with pytest.raises(ValueError):
        verify_primary_restore(proof, probe, [1, 2])


def test_empty_group_digest_must_match_count():
    empty = group_inventory([])
    with pytest.raises(ValueError, match="empty group"):
        rows_digest([dict(empty, row_count=1)])
    with pytest.raises(ValueError, match="empty group"):
        rows_digest([dict(empty, rows_sha256="ab" * 32)])


def test_envelope_reservations_are_atomic_across_multiple_ranges(probe, proof):
    first, last = proof["destination_groups"]
    # Voters of a single restored group may use the same physical envelope.
    for field in (
        "envelope_sha256",
        "reopened_envelope_sha256",
        "successor_envelope_sha256",
    ):
        first["voters"][1][field] = first["voters"][0][field]
    retained = last["voters"][1]["envelope_sha256"]
    reserved = {retained}
    with pytest.raises(ValueError, match="reused native primary restore envelope"):
        verify_primary_restore(proof, probe, [1, 2], reserved)
    assert reserved == {retained}
    last["voters"][1].update(
        envelope_sha256="ff" * 32,
        reopened_envelope_sha256="ff" * 32,
        successor_envelope_sha256="ff" * 32,
    )
    verify_primary_restore(proof, probe, [1, 2], reserved)
    assert reserved == {
        retained,
        first["voters"][0]["envelope_sha256"],
        last["voters"][0]["envelope_sha256"],
        "ff" * 32,
    }
    with pytest.raises(ValueError, match="reused native primary restore envelope"):
        verify_primary_restore(proof, probe, [1, 2], reserved)


def test_successor_requires_independent_pin_even_with_unanimous_voters(proof, probe):
    group = proof["destination_groups"][1]
    group["successor_sha256"] = "ea" * 32
    for voter in group["voters"]:
        voter.update(written_sha256="ea" * 32, successor_sha256="ea" * 32)
    reserved = set()
    with pytest.raises(ValueError, match="successor scans"):
        verify_primary_restore(proof, probe, [1, 2], reserved)
    assert not reserved
