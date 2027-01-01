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
import os
import re
import struct
import sys
from pathlib import Path

import pytest

from recovery.quepaxa_compaction import verify_compaction
from recovery.quepaxa_journals import (
    SNAPSHOT_NAME,
    TRANSFER_NAMES,
    check_result_journals,
    confirmed_learner_progress,
    live_checkpoint,
    live_generation_checkpoint,
    require_transfer_coverage,
    resolve_generation,
    stopped_generation_checkpoint,
    transfer_member,
)
from recovery.replica_directories import Directory
from recovery.retained_inventory import directory_envelope_members


def test_confirmed_learner_progress_matches_native_writer():
    # The native test in quepaxa/handoff_client.zig writes and syncs this
    # exact marker through SnapshotResume.save before hashing the file.
    marker = confirmed_learner_progress(bytes([4]) * 32, 11, bytes([5]) * 32, 4096)
    assert len(marker) == 120
    assert hashlib.sha256(marker).hexdigest() == (
        "42a7e3ad0cfca828c060fe6055987e652fbb925f97423870fd4323a960743dc8"
    )


def test_confirmed_learner_progress_accepts_native_handoff_limit():
    size = 16 << 30
    marker = confirmed_learner_progress(bytes([4]) * 32, 11, bytes([5]) * 32, size)
    assert struct.unpack_from("<QQ", marker, 72) == (size, size)


@pytest.mark.parametrize(
    ("slot", "invalid"),
    [
        (0, bytes(32)),
        (0, b"a" * 31),
        (1, True),
        (1, 0),
        (1, 2**64),
        (2, b"b" * 33),
        (2, bytes(32)),
        (3, 120),
        (3, (16 << 30) + 1),
        (3, 2**64),
        (3, 128.0),
    ],
)
def test_confirmed_learner_progress_requires_complete_cut(slot, invalid):
    arguments = [bytes([4]) * 32, 11, bytes([5]) * 32, 4096]
    arguments[slot] = invalid
    with pytest.raises(ValueError, match="learner confirmation"):
        confirmed_learner_progress(*arguments)


def test_voter_transfer_names_match_native_storage():
    """New native snapshot spools must participate in retirement inventory."""
    src = Path(__file__).resolve().parents[1] / "zig/pkg/antfly/src"
    names = set()
    for path in (
        *src.glob("quepaxa/*.zig"),
        *src.glob("data/quepaxa*.zig"),
        *src.glob("metadata/quepaxa*.zig"),
    ):
        source = path.read_text()
        for suffix in re.findall(r'\bsnapshot_name\s*\+\+\s*"(\.[a-z0-9.-]+)"', source):
            names.add(SNAPSHOT_NAME + suffix)
        for name in re.findall(r'"(quepaxa-[a-z0-9.-]+)"', source):
            if name.endswith((".partial", ".rewrap")):
                names.add(name)
            elif any(kind in name for kind in ("snapshot", "archive", "learner")):
                if re.search(r"\.v[0-9]+$", name):
                    names.update((name, name + ".partial"))
    assert names == TRANSFER_NAMES
    assert transfer_member("node-4-learner.partial")
    assert transfer_member("node-4-learner-" + "ab" * 32 + ".snapshot")
    assert not transfer_member("quepaxa-voter-snapshot.partial.progress")


def selector_bytes(
    magic=b"QWG1",
    *,
    generation_id=b"\x01" * 16,
    cut_index=17,
    cut_hash=b"h" * 32,
    snapshot_index=17,
    snapshot_hash=b"h" * 32,
):
    from blake3 import blake3

    payload = struct.pack(
        "<4s16sQ32sQ32s",
        magic,
        generation_id,
        cut_index,
        cut_hash,
        snapshot_index,
        snapshot_hash,
    )
    return payload + blake3(payload).digest()


def walk(root):
    return directory_envelope_members(root, track_payloads=True)[2]


def select(root, raw):
    (root / "quepaxa-voter-wal.v1").write_bytes(raw)
    selected = root / ("quepaxa-wal-" + raw[4:20].hex())
    (selected / "wal").mkdir(parents=True)
    (selected / "quepaxa-compaction-snapshot.v1").write_bytes(
        b"selected snapshot" + bytes(88) + b"c" * 32
    )
    return selected


@pytest.fixture
def voter(tmp_path):
    root = tmp_path.resolve() / "group-13/node-4"
    (root / "wal").mkdir(parents=True)
    return root


def test_initial_voter_ignores_unpublished_candidate(voter, monkeypatch):
    (voter / ("quepaxa-wal-" + "00" * 16) / "wal").mkdir(parents=True)
    monkeypatch.setitem(sys.modules, "blake3", None)
    initial = resolve_generation(voter, walk(voter))
    assert initial.wal == voter / "wal"
    assert initial.checkpoint_dir == voter
    assert initial.selector_sha256 is initial.generation_id is initial.snapshot is None


def test_transfer_coverage_counts_packages_without_learner_identifiers(voter):
    (voter / ("node-1234-learner-" + "ab" * 32 + ".snapshot")).write_bytes(b"package")
    (voter / "node-1234-learner.partial").write_bytes(b"stage")
    with pytest.raises(ValueError, match="QuePaxa snapshot package") as error:
        require_transfer_coverage(walk(voter), [voter / "quepaxa-handoff-archive.v1"])
    message = str(error.value)
    assert "(unexpected=2, unexpected_partial=1, missing=1)" in message
    assert "1234" not in message and "ab" * 32 not in message


@pytest.mark.parametrize(
    "fault,diagnostic",
    [
        ("initial", "initial_wal=True"),
        ("stage", "unselected_generations=1"),
        ("other_wal", "unselected_generations=1, extra_keys=1"),
        ("extra", "extra_keys=16"),
        ("required", "missing_dependencies=1"),
        ("raft", "raft_snapshot_members=1"),
        ("selected_key", "missing_key=True"),
        ("source", "wrong_source=True"),
    ],
)
def test_compaction_rejects_unaccounted_members_before_replay(voter, fault, diagnostic):
    # Resolution may ignore a private stage. Retirement must account for the
    # complete stopped root, even before a staged WAL acquires its envelope.
    selected = select(voter, selector_bytes(b"QWG3"))
    source = selected / "wal/directory.key"
    if fault != "selected_key":
        source.write_bytes(b"envelope")
    if fault != "initial":
        (voter / "wal").rmdir()
    if fault in ("stage", "other_wal"):
        candidate = voter / ("quepaxa-wal-" + "ab" * 16)
        candidate.mkdir()
        if fault == "other_wal":
            (candidate / "wal").mkdir()
            (candidate / "wal/directory.key").write_bytes(b"staged")
    if fault == "extra":
        for i in range(16):
            extra = voter / f"private-volume-{i}"
            extra.mkdir()
            (extra / "directory.key").write_bytes(b"secret")
    if fault == "required":
        other = voter / "private-volume/wal"
        other.mkdir(parents=True)
        (other / "wal.protection").write_bytes(b"marker")
    if fault == "raft":
        (voter / "snapshots").mkdir()
        (voter / "snapshots/private-volume").write_bytes(b"snapshot")
    if fault == "source":
        source = selected / "private-volume/directory.key"
    copy = {
        "owner": "quepaxa-wal/" + "ce" * 32 + "/2/13/1/4",
        "quepaxa_generation": {"id": "01" * 16},
    }
    observed = []
    with pytest.raises(ValueError, match="unexpected QuePaxa generation") as error:
        verify_compaction(copy, "unused", source, observed, 0, pytest.fail)
    assert not observed
    message = str(error.value)
    assert diagnostic in message
    assert len(message) < 256
    assert "private-volume" not in message and str(voter) not in message
    assert "ab" * 16 not in message and "01" * 16 not in message


@pytest.mark.parametrize(
    "magic,mode",
    [(b"QWG1", "root"), (b"QWG2", "install_snapshot"), (b"QWG3", "copied")],
)
def test_selected_voter_uses_exact_anchor_and_checkpoint_directory(voter, magic, mode):
    raw = selector_bytes(magic, generation_id=bytes(range(16)))
    selected = select(voter, raw)
    (voter / ("quepaxa-wal-" + "ff" * 16) / "wal").mkdir(parents=True)
    before = walk(voter)
    actual = resolve_generation(voter, before)
    assert actual.generation_id == bytes(range(16))
    assert actual.wal == selected / "wal"
    assert actual.snapshot == selected / "quepaxa-compaction-snapshot.v1"
    assert actual.checkpoint == mode
    assert actual.checkpoint_dir == (voter if mode == "root" else selected)
    assert actual.cut_hash == actual.snapshot_hash == b"h" * 32
    assert actual.cut_index == actual.snapshot_index == 17
    assert actual.selector_sha256 == hashlib.sha256(raw).hexdigest()
    assert walk(voter) == before


@pytest.mark.parametrize("magic", [b"QWG1", b"QWG3"])
def test_selected_snapshot_may_precede_committed_cut(voter, magic):
    select(voter, selector_bytes(magic, cut_index=2**64 - 1, cut_hash=b"c" * 32))
    result = resolve_generation(voter, walk(voter))
    assert result.cut_index == 2**64 - 1 and result.cut_hash == b"c" * 32
    assert result.snapshot_index == 17 and result.snapshot_hash == b"h" * 32


@pytest.mark.parametrize(
    "fault",
    [
        "short",
        "long",
        "checksum",
        "magic",
        "zero",
        "future",
        "conflict",
        "install_behind",
        "missing_checksum_library",
    ],
)
def test_invalid_generation_never_reverts_to_original(voter, fault, monkeypatch):
    from test_collect_quepaxa_data_inventory import write_results

    write_results(voter, b"QPC2")
    raw = selector_bytes()
    if fault == "short":
        raw = raw[:-1]
    elif fault == "long":
        raw += b"x"
    elif fault == "checksum":
        raw = raw[:8] + bytes([raw[8] ^ 1]) + raw[9:]
    elif fault == "magic":
        raw = selector_bytes(b"QWG4")
    elif fault == "zero":
        raw = selector_bytes(snapshot_index=0)
    elif fault == "future":
        raw = selector_bytes(snapshot_index=18)
    elif fault == "conflict":
        raw = selector_bytes(snapshot_hash=b"x" * 32)
    elif fault == "install_behind":
        raw = selector_bytes(b"QWG2", cut_index=18)
    else:
        monkeypatch.setitem(sys.modules, "blake3", None)
    select(voter, raw)
    with pytest.raises(ValueError, match="QuePaxa"):
        resolve_generation(voter, walk(voter))
    with pytest.raises(ValueError, match="QuePaxa"):
        live_checkpoint(voter, 13, {})


@pytest.mark.parametrize(
    "fault", ["missing", "symlink", "unsettled", "older", "snapshot", "cut"]
)
def test_live_checkpoint_requires_settled_selected_cursor(voter, fault):
    from test_collect_quepaxa_data_inventory import write_results

    write_results(voter, b"QPC2")
    # The fixture's applied index is 20 with prefix h. It can legitimately
    # lag the committed cut but must agree with every overlapping anchor.
    cut = 20 if fault == "cut" else 21
    snapshot = {"older": 21, "snapshot": 20}.get(fault, 17)
    selected = select(
        voter,
        selector_bytes(
            b"QWG3",
            cut_index=cut,
            cut_hash=b"x" * 32,
            snapshot_index=snapshot,
            snapshot_hash=b"x" * 32,
        ),
    )
    path = selected / "quepaxa-applied.v1"
    if fault == "symlink":
        path.symlink_to(voter / path.name)
    elif fault != "missing":
        write_results(selected, b"QPR2" if fault == "unsettled" else b"QPC6")
    with pytest.raises((ValueError, FileNotFoundError)):
        live_checkpoint(voter, 13, {})


@pytest.mark.parametrize("member", ["selector", "generation", "wal", "snapshot"])
@pytest.mark.parametrize("fault", ["missing_pin", "disappeared", "changed", "alias"])
def test_selection_requires_pinned_physical_members(voter, member, fault):
    selected = select(voter, selector_bytes())
    path = {
        "selector": voter / "quepaxa-voter-wal.v1",
        "generation": selected,
        "wal": selected / "wal",
        "snapshot": selected / "quepaxa-compaction-snapshot.v1",
    }[member]
    pins = walk(voter)
    if fault == "missing_pin":
        del pins[path]
    elif fault == "changed":
        if path.is_dir():
            (path / "injected").touch()
        else:
            path.write_bytes(path.read_bytes())
            # A same-content write can share the pin's filesystem clock tick.
            os.utime(path, ns=(0, 0))
    else:
        previous = voter.parent / "previous"
        path.rename(previous)
        if fault == "alias":
            path.symlink_to(previous)
    with pytest.raises(ValueError, match="QuePaxa"):
        resolve_generation(voter, pins)


@pytest.mark.parametrize("member", ["root", "generation", "wal"])
def test_selection_rechecks_names_when_directory_stat_is_unchanged(voter, member):
    from recovery.evidence import file_generation

    selected = select(voter, selector_bytes())
    directory = {"root": voter, "generation": selected, "wal": selected / "wal"}[member]
    pins = walk(voter)
    (directory / "injected").touch()
    # Model an edit within one clock tick on a preallocated directory.
    pins[directory] = file_generation(directory.lstat())
    with pytest.raises(ValueError, match="unlisted QuePaxa generation member"):
        resolve_generation(voter, pins)


def test_dangling_selector_is_not_an_initial_wal(voter):
    selector = voter / "quepaxa-voter-wal.v1"
    selector.symlink_to("missing")
    from recovery.evidence import file_generation

    with pytest.raises(ValueError, match="unlisted"):
        resolve_generation(voter, {voter: file_generation(voter.lstat())})


@pytest.mark.parametrize("magic", [b"QWG1", b"QWG2", b"QWG3"])
def test_result_verification_follows_published_cursor(voter, magic):
    from test_collect_quepaxa_data_inventory import SHARDS, SCOPE, write_results

    selected = select(
        voter, selector_bytes(magic, cut_hash=b"c" * 32, snapshot_hash=b"c" * 32)
    )
    directory, other = (voter, selected) if magic == b"QWG1" else (selected, voter)
    write_results(directory)
    (other / "quepaxa-applied.v1").write_bytes(b"stale")
    pins = walk(voter)
    expected = (
        resolve_generation(voter, pins),
        (directory / "quepaxa-applied.v1").read_bytes(),
    )
    assert live_generation_checkpoint(voter, 13, {}) == expected
    assert stopped_generation_checkpoint(voter, 13, pins) == expected
    owner = SHARDS[1].wal_owner(4, SCOPE.encode().hex())
    target = Directory("wal", str((selected / "wal").relative_to(voter)), owner)
    check_result_journals(voter, walk(voter), [target])
    with pytest.raises(ValueError, match="selected generation"):
        check_result_journals(voter, walk(voter), [Directory("wal", "wal", owner)])
    (directory / "quepaxa-results-prefix.v1").unlink()
    with pytest.raises(ValueError, match="missing"):
        check_result_journals(voter, walk(voter), [target])


def test_stopped_generation_cursor_cannot_switch_to_a_newer_checkpoint(voter):
    from test_collect_quepaxa_data_inventory import write_results

    selected = select(voter, selector_bytes(b"QWG3"))
    write_results(selected)
    pins = walk(voter)
    path = selected / "quepaxa-applied.v1"
    path.rename(voter.parent / "previous")
    write_results(selected, b"QPC6")
    # Live reads can follow normal application progress within this WAL.
    assert live_generation_checkpoint(voter, 13, {})[1] == path.read_bytes()
    with pytest.raises(ValueError, match="changed"):
        stopped_generation_checkpoint(voter, 13, pins)


@pytest.mark.parametrize(
    "group,app,epoch", [(13, 92, 2), (12, 92, 2), (13, 91, 2), (13, 92, 1)]
)
def test_stopped_generation_checks_unselected_successor_identity(
    voter, group, app, epoch
):
    from test_collect_quepaxa_data_inventory import write_results

    if epoch == 2:
        voter = voter.rename(voter.with_name("node-4-quepaxa-epoch-2"))
    write_results(voter)
    package = voter / "quepaxa-compaction-snapshot.v1"
    package.write_bytes(
        b"AFQASNP4" + struct.pack(">QQQ", group, app, 20) + b"h" * 32 + bytes(25)
    )
    if (group, app, epoch) != (13, 92, 2):
        with pytest.raises(ValueError, match="successor snapshot identity"):
            stopped_generation_checkpoint(voter, 13, walk(voter))
    else:
        selected, raw = stopped_generation_checkpoint(voter, 13, walk(voter))
        assert selected.snapshot == package and selected.checkpoint == "successor"
        assert raw == (voter / "quepaxa-applied.v1").read_bytes()


def test_copied_archive_must_cover_snapshot(voter):
    from test_collect_quepaxa_data_inventory import SHARDS, SCOPE, write_results

    selected = select(voter, selector_bytes(b"QWG3", cut_index=21, snapshot_index=18))
    write_results(selected)
    target = Directory(
        "wal",
        str((selected / "wal").relative_to(voter)),
        SHARDS[1].wal_owner(4, SCOPE.encode().hex()),
    )
    with pytest.raises(ValueError, match="predates"):
        check_result_journals(voter, walk(voter), [target])


def test_installed_journal_requires_exact_restored_snapshot_claim(voter):
    from test_collect_quepaxa_data_inventory import SHARDS, SCOPE, write_results

    selected = select(voter, selector_bytes(b"QWG2", cut_index=16, snapshot_index=16))
    write_results(selected)
    target = Directory(
        "wal",
        str((selected / "wal").relative_to(voter)),
        SHARDS[1].wal_owner(4, SCOPE.encode().hex()),
    )
    with pytest.raises(ValueError, match="installed snapshot claim"):
        check_result_journals(voter, walk(voter), [target])


@pytest.mark.parametrize("fault", ["truncated", "mismatched"])
def test_installed_snapshot_claim_binds_package_tag(voter, fault):
    from test_collect_quepaxa_data_inventory import SHARDS, SCOPE, write_results

    selected = select(
        voter, selector_bytes(b"QWG2", cut_hash=b"c" * 32, snapshot_hash=b"c" * 32)
    )
    write_results(selected)
    target = Directory(
        "wal",
        str((selected / "wal").relative_to(voter)),
        SHARDS[1].wal_owner(4, SCOPE.encode().hex()),
    )
    package = selected / "quepaxa-compaction-snapshot.v1"
    package.write_bytes(bytes(120) if fault == "truncated" else bytes(100) + b"d" * 32)
    message = (
        "truncated QuePaxa installation package"
        if fault == "truncated"
        else "installed snapshot claim"
    )
    with pytest.raises(ValueError, match=message):
        check_result_journals(voter, walk(voter), [target])
    with pytest.raises(ValueError, match=message):
        live_checkpoint(voter, 13, {})
    with pytest.raises(ValueError, match=message):
        stopped_generation_checkpoint(voter, 13, walk(voter))
