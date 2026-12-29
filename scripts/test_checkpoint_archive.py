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

"""Offline managed checkpoint verify evidence, independent of any live cluster."""

import copy
import hashlib
import json
import sys

import pytest

from recovery.checkpoint_archive import checkpoint_archive_dependencies


def _descriptor(role, scope, member, key):
    return dict(
        version=1,
        role=role,
        scope=scope,
        member=member,
        revision=1,
        key_reference=key,
        key_version=None,
        cipher="aes256-gcm",
        recovery="cold_reopen_and_read",
    )


def _journal():
    return dict(
        format="directory_key",
        index_format="primary",
        store_id="ab" * 16,
        required_wal_cipher="aes256-gcm",
        wrapping_key_id="journal-before",
        envelope_cipher="aes256-gcm",
        size_bytes=256,
        sha256="cd" * 32,
        expected_inherited_journal_marker_sha256="ef" * 32,
        key_dependency=_descriptor(
            "directory",
            "antfly/directory-primary-key/v1",
            "checkpoint-operator",
            "journal-before",
        ),
    )


def verified_checkpoint_report(journal):
    """Two complete retained transitions with four independent manifest keys."""
    scope = dict(metadata_incarnation="0123456789abcdef" * 2, data_group=37)
    genesis = dict(scope=scope, revision=42, cohort=[0x8F] * 32)
    prior = dict(scope=scope, revision=51, cohort=[0x90] * 32)
    published = dict(scope=scope, revision=56, cohort=[0x91] * 32)
    # BLAKE3 of the encoded predecessor, cohort, source hash and membership
    # coordinates under the managed-checkpoint-membership/v1 domain.
    ref = dict(
        data_group=37,
        operation=list(
            bytes.fromhex(
                "50f2ddaab1ce631d6c4922a0a6da48baece9715a190a7b4c73b3d0af04ba0d89"
            )
        ),
    )

    def seal(floor, index, term, donor, digest):
        return dict(
            cut=dict(
                group=37, index=index, term=term, donor=donor, cohort=floor["cohort"]
            ),
            manifest_sha256=[digest] * 32,
        )

    def manifest(sealed, key):
        member = (
            "ab" * 16 + "/group-{group}/index-{index}/term-{term}/donor-{donor}"
        ).format(**sealed["cut"])
        return dict(
            manifest_sha256=sealed["manifest_sha256"],
            key_dependency=_descriptor(
                "raft_manifest", "antfly/data-raft/cohort-checkpoint/v1", member, key
            ),
        )

    source = seal(prior, 10, 8, 1, 0x92)
    converted = seal(published, 16, 9, 2, 0x93)
    decision = dict(
        version=1,
        predecessor=prior,
        authorized_revision=53,
        sealed=source,
        membership=dict(
            generation=9, joint_term=8, joint_index=12, exit_term=9, exit_index=14
        ),
        target=dict(converted=converted, recipients_sha256=[0x94] * 32),
        cut=dict(
            **scope,
            catalog_revision=55,
            leader_term=9,
            leader=2,
            cohort=published["cohort"],
            nonce=[0x95] * 32,
        ),
    )
    checksum = [0x96] * 32
    previous = [0x97] * 32
    result = dict(
        binding=dict(ref=ref, voters=3),
        journal=journal,
        generation=16,
        failure=None,
        next=dict(
            ref=ref,
            generation=16,
            phase="verify",
            slot=None,
            paused=False,
            pending_command=None,
            receipts_sha256=[0x98] * 32,
        ),
        confirmed=dict(
            ref=ref,
            observed=True,
            live=None,
            receipt=None,
            collected_sha256=None,
            installed=3,
            approvals=3,
            decision=decision,
            published=published,
            checksum=checksum,
            archive_page=None,
            command_sha256=[0x99] * 32,
        ),
        archive_dependencies=[
            dict(
                published=published,
                checksum=checksum,
                origin=genesis,
                predecessor=prior,
                previous_checksum=previous,
                source=manifest(source, "source-current"),
                converted=manifest(converted, "converted-current"),
            ),
            dict(
                published=prior,
                checksum=previous,
                origin=genesis,
                predecessor=genesis,
                previous_checksum=None,
                source=manifest(seal(genesis, 1, 6, 2, 0x9A), "source-retained"),
                converted=manifest(seal(prior, 6, 7, 1, 0x9B), "converted-retained"),
            ),
        ],
    )
    # Native JSON has no aliases between the cursor, observation and archive.
    return json.loads(json.dumps(result))


def test_verified_checkpoint_report_preserves_retained_manifests():
    journal = _journal()
    report = verified_checkpoint_report(journal)
    dependencies = checkpoint_archive_dependencies(report, journal=journal)
    assert isinstance(dependencies, tuple)
    assert [row.key_reference for row in dependencies] == [
        "source-current",
        "converted-current",
        "source-retained",
        "converted-retained",
    ]
    assert [row.role for row in dependencies] == [
        "checkpoint_source",
        "checkpoint_converted",
    ] * 2
    for row, revision, digest in zip(
        dependencies, (56, 56, 51, 51), ("92", "93", "9a", "9b"), strict=True
    ):
        assert row.scope == "directory_key"
        assert row.member == f"revision-{revision}/{row.role}/{digest * 32}"
        assert row.ciphers == frozenset({"aes256-gcm"})
        assert row.envelope.key_reference == row.key_reference
        assert row.recovery == "cold_reopen_and_read"
        assert row.envelope.role == "raft_manifest"
        assert row.envelope.member.startswith("ab" * 16 + "/group-37/")
    assert report == verified_checkpoint_report(journal)


def test_shared_wrapper_preserves_distinct_revision_and_role():
    journal = _journal()
    report = verified_checkpoint_report(journal)
    pages = report["archive_dependencies"]
    for page in pages:
        for role in ("source", "converted"):
            page[role]["key_dependency"]["key_reference"] = "shared"
    # A publication can be retained as the next transition's source.
    pages[1]["converted"] = copy.deepcopy(pages[0]["source"])
    uses = checkpoint_archive_dependencies(report, journal=journal)
    assert {u.key_reference for u in uses} == {"shared"}
    assert len({u.member for u in uses}) == 4
    assert uses[0].envelope == uses[3].envelope
    pages[1]["converted"]["key_dependency"]["key_reference"] = "different"
    with pytest.raises(ValueError, match="conflicting manifest"):
        checkpoint_archive_dependencies(report, journal=journal)


@pytest.mark.parametrize(
    "index,term,donor",
    [
        (2, 6, 1),  # No room for both joint and stable membership entries.
        (11, 8, 1),  # Later than the next source.
        (9, 9, 1),  # Higher term than the next source.
        (10, 7, 1),  # Same index as the next source but a different term.
        (10, 8, 2),  # Same position but a different donor.
        (10, 8, 1),  # Same position and donor but a different manifest.
    ],
)
def test_retained_transition_requires_ordered_raft_cuts(index, term, donor):
    journal = _journal()
    report = verified_checkpoint_report(journal)
    retained = report["archive_dependencies"][1]["converted"]["key_dependency"]
    retained["member"] = (
        "ab" * 16 + f"/group-37/index-{index}/term-{term}/donor-{donor}"
    )
    with pytest.raises(ValueError, match="manifest transition"):
        checkpoint_archive_dependencies(report, journal=journal)


def test_retained_transition_allows_two_membership_entries_in_one_term():
    journal = _journal()
    report = verified_checkpoint_report(journal)
    retained = report["archive_dependencies"][1]["converted"]["key_dependency"]
    retained["member"] = "ab" * 16 + "/group-37/index-3/term-6/donor-1"
    assert len(checkpoint_archive_dependencies(report, journal=journal)) == 4


def test_single_transition_starts_at_original_activation():
    journal = _journal()
    report = verified_checkpoint_report(journal)
    page, _ = report["archive_dependencies"]
    page["origin"] = page["predecessor"]
    page["previous_checksum"] = None
    report["archive_dependencies"] = [page]
    # Zig's byte arrays serialize as strings whenever they contain valid UTF-8.
    page["published"]["scope"]["metadata_incarnation"] = list(b"0123456789abcdef" * 2)
    page["checksum"] = "é" * 16
    report["confirmed"]["checksum"] = list(page["checksum"].encode())
    assert len(checkpoint_archive_dependencies(report, journal=journal)) == 2


@pytest.mark.parametrize(
    "failure", ["missing", "failed", "preview", "publish", "stale", "paused"]
)
def test_only_a_confirmed_verify_report_is_eligible(failure):
    journal = _journal()
    report = verified_checkpoint_report(journal)
    if failure == "missing":
        report = None
    elif failure == "failed":
        report["failure"] = "CheckpointActivationChanged"
    elif failure == "preview":
        report["confirmed"] = report["archive_dependencies"] = None
    elif failure == "publish":
        report["archive_dependencies"] = None
    elif failure == "stale":
        report["generation"] += 1
    else:
        report["next"]["paused"] = True
    with pytest.raises(ValueError):
        checkpoint_archive_dependencies(report, journal=journal)


@pytest.mark.parametrize(
    "fault",
    [
        "foreign",
        "truncated",
        "reordered",
        "appended",
        "fork",
        "same-revision",
        "changed-origin",
        "premature-origin",
        "dangling",
        "wrong-operation",
        "zero-operation",
        "no-pages",
    ],
)
def test_checkpoint_chain_requires_every_predecessor(fault):
    journal = _journal()
    report = verified_checkpoint_report(journal)
    pages = report["archive_dependencies"]
    latest, oldest = pages
    if fault == "foreign":
        oldest["predecessor"]["scope"]["metadata_incarnation"] = "f" * 32
    elif fault == "truncated":
        pages.pop()
    elif fault == "reordered":
        pages.reverse()
    elif fault == "appended":
        pages.append(copy.deepcopy(oldest))
    elif fault == "fork":
        latest["previous_checksum"] = [15] * 32
    elif fault == "same-revision":
        oldest["predecessor"]["revision"] = oldest["published"]["revision"]
    elif fault == "changed-origin":
        oldest["origin"]["cohort"] = oldest["predecessor"]["cohort"] = [4] * 32
    elif fault == "premature-origin":
        latest["previous_checksum"] = None
    elif fault == "dangling":
        oldest["previous_checksum"] = [2] * 32
    elif fault in ("wrong-operation", "zero-operation"):
        for part in ("binding", "confirmed", "next"):
            report[part]["ref"]["operation"] = [int(fault == "wrong-operation")] * 32
    else:
        pages.clear()
    with pytest.raises(ValueError):
        checkpoint_archive_dependencies(report, journal=journal)


@pytest.mark.parametrize("index", (0, 1))
@pytest.mark.parametrize("role", ("source", "converted"))
@pytest.mark.parametrize(
    "change",
    [
        {"version": 2},
        {"cipher": "aes128-gcm"},
        {"scope": "antfly/directory-primary-key/v1"},
        {"role": "directory"},
        {"key_version": "1"},
        {"key_reference": ""},
        {"recovery": "disposable"},
        {"member": "ab" * 16 + "/group-037/index-1/term-8/donor-1"},
        {"member": "ab" * 16 + "/group-38/index-2/term-8/donor-1"},
        {"member": "cd" * 16 + "/group-37/index-3/term-8/donor-1"},
        {"member": "ab" * 16 + "/group-37/index-3/term-8/donor-18446744073709551616"},
    ],
)
def test_every_checkpoint_manifest_requires_a_valid_envelope(index, role, change):
    journal = _journal()
    report = verified_checkpoint_report(journal)
    report["archive_dependencies"][index][role]["key_dependency"].update(change)
    with pytest.raises(ValueError):
        checkpoint_archive_dependencies(report, journal=journal)


@pytest.mark.parametrize(
    "path,value",
    [
        ("journal.sha256", "f" * 64),
        ("journal.store_id", "cd" * 16),
        ("journal.key_dependency.member", "other-owner"),
        ("next.phase", "publish"),
        ("next.ref.data_group", 42),
        ("confirmed.observed", False),
        ("confirmed.approvals", 2),
        ("confirmed.installed", 2),
        ("confirmed.ref.operation", [1] * 32),
        ("confirmed.published.cohort", [7] * 32),
        ("confirmed.checksum", [8] * 32),
        ("confirmed.decision.predecessor.revision", 50),
        ("confirmed.decision.authorized_revision", 54),
        ("confirmed.decision.cut.catalog_revision", 56),
        ("confirmed.decision.cut.leader_term", 8),
        ("confirmed.decision.membership.joint_index", 9),
        ("confirmed.decision.membership.exit_index", 17),
        ("confirmed.decision.target.converted.cut.donor", 1),
        ("confirmed.decision.target.converted.manifest_sha256", [3] * 32),
        ("confirmed.decision.sealed.manifest_sha256", [3] * 32),
        ("archive_dependencies.0.source.manifest_sha256", [5] * 32),
        ("archive_dependencies.0.converted.manifest_sha256", [5] * 32),
        (
            "archive_dependencies.0.source.key_dependency.member",
            "ab" * 16 + "/group-37/index-9/term-8/donor-1",
        ),
        ("archive_dependencies.1.source.manifest_sha256", [0] * 32),
        (
            "archive_dependencies.1.source.manifest_sha256",
            list(hashlib.sha256().digest()),
        ),
        ("archive_dependencies.1.converted.manifest_sha256", [True] * 32),
        ("archive_dependencies.1.origin.cohort", [256] * 32),
    ],
)
def test_checkpoint_publication_must_match_authenticated_cut(path, value):
    journal = _journal()
    report = verified_checkpoint_report(journal)
    row = report
    *parts, field = path.split(".")
    for key in parts:
        row = row[int(key)] if isinstance(row, list) else row[key]
    row[field] = value
    with pytest.raises(ValueError):
        checkpoint_archive_dependencies(report, journal=journal)


def _objects(value):
    if type(value) is dict:
        yield value
        for child in value.values():
            yield from _objects(child)
    elif type(value) is list:
        for child in value:
            yield from _objects(child)


def test_strict_json_fields_types_and_no_unhandled_malformed_values():
    journal = _journal()
    report = verified_checkpoint_report(journal)
    for record in _objects(report):
        record["secret"] = "unexpected"
        with pytest.raises(ValueError):
            checkpoint_archive_dependencies(report, journal=journal)
        del record["secret"]
        for name, value in list(record.items()):
            del record[name]
            with pytest.raises(ValueError):
                checkpoint_archive_dependencies(report, journal=journal)
            # Catch Python's equal int/float and int/bool semantics too.
            if type(value) is int:
                record[name] = float(value)
            elif type(value) is bool:
                record[name] = int(value)
            else:
                record[name] = [] if value is None else None
            with pytest.raises(ValueError):
                checkpoint_archive_dependencies(report, journal=journal)
            record[name] = value
    # The caller's approved receipt requires the same strict validation.
    journal["key_dependency"]["version"] = True
    with pytest.raises(ValueError):
        checkpoint_archive_dependencies(report, journal=journal)


def test_checkpoint_operation_requires_blake3(monkeypatch):
    monkeypatch.setitem(sys.modules, "blake3", None)
    journal = _journal()
    with pytest.raises(ValueError, match="requires the blake3 package"):
        checkpoint_archive_dependencies(
            verified_checkpoint_report(journal), journal=journal
        )
