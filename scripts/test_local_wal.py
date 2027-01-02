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

"""Pin stopped local QuePaxa journals during rewrap and disk replacement."""

import shutil
import zlib
from pathlib import Path
from types import SimpleNamespace

import pytest
from blake3 import blake3
from recovery import local_data, local_fleet, local_voters, local_wal
from recovery.local_receipts import DataProgress
from recovery.quepaxa import DataProgress as JournalProgress
from recovery.quepaxa import Shard
from recovery.quepaxa_journals import SELECTOR_NAME, TRANSFER_NAMES
from test_local_receipts import data_cursor, fleet_report
from test_quepaxa_journals import select, selector_bytes


def _root(node):
    raw = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes([node]) * 16
    return raw + zlib.crc32(raw).to_bytes(4, "little")


@pytest.fixture
def initial_drill(monkeypatch, tmp_path):
    workspace = tmp_path.resolve()
    api = SimpleNamespace(credentials={}, processes={}, stop=lambda node: None)
    monkeypatch.setattr(local_voters, "MetadataCluster", lambda *args, **kwargs: api)
    storage = local_voters.LocalRoots(workspace, local_data.DataDrill.voters)
    drill = local_data.DataDrill(Path(__file__).resolve(), workspace, storage)
    drill.groups = (13, 9, 25)
    for node in local_voters.DATA:
        replicas = storage.paths[node] / "replicas"
        replicas.mkdir()
        (replicas / "root_identity.checkpoint").write_bytes(_root(node))
        for i, group in enumerate(drill.groups):
            voter = replicas / f"group-{group}/node-{node}"
            (voter / "wal").mkdir(parents=True)
            (voter / "wal/directory.key").write_bytes(b"original")
            (voter / "quepaxa-applied.v1").write_bytes(
                bytes.fromhex(data_cursor(group, 17 + i, 17))
            )
    return drill


@pytest.mark.parametrize(
    "fault",
    [
        "QWG1",
        "QWG2",
        "QWG3",
        "damaged",
        "unselected",
        "link",
        "epoch",
        "learner",
        "learner-partial",
        "cursor-link",
        "key-link",
        "wal-link",
        "root-link",
        "bad-root",
        "empty-key",
        "bad-cursor",
        "history",
        "retired",
        *sorted(TRANSFER_NAMES),
    ],
)
def test_never_fall_back_to_an_initial_cursor(initial_drill, tmp_path, fault):
    replicas = initial_drill.storage.paths[4] / "replicas"
    voter = replicas / "group-25/node-4"
    if fault.startswith("QWG"):
        selected = select(voter, selector_bytes(fault.encode()))
        (selected / "wal/directory.key").write_bytes(b"replacement")
        (selected / "quepaxa-applied.v1").write_bytes(
            bytes.fromhex(data_cursor(25, 19, 18))
        )
    elif fault == "damaged":
        (voter / SELECTOR_NAME).write_bytes(b"QWG")
    elif fault == "unselected":
        (voter / ("quepaxa-wal-" + "01" * 16)).mkdir()
    elif fault == "link":
        (voter / SELECTOR_NAME).symlink_to("missing")
    elif fault == "epoch":
        (voter.parent / "node-4-quepaxa-epoch-2").mkdir()
    elif fault == "history":
        (replicas / "quepaxa-history-archives/other/.pending-25-1").mkdir(parents=True)
    elif fault == "retired":
        (voter / ("quepaxa-retired-wal-" + "01" * 32)).mkdir()
    elif fault == "learner":
        (voter.parent / ("node-5-learner-" + "ab" * 32 + ".snapshot")).touch()
    elif fault == "learner-partial":
        (voter.parent / "node-4-learner.partial").touch()
    elif fault == "bad-root":
        (replicas / "root_identity.checkpoint").write_bytes(_root(4)[:-4] + bytes(4))
    elif fault == "bad-cursor":
        cursor = voter / "quepaxa-applied.v1"
        cursor.write_bytes(cursor.read_bytes()[:-32] + bytes(32))
    elif fault == "empty-key":
        (voter / "wal/directory.key").write_bytes(b"")
    elif fault.endswith("-link"):
        path = {
            "cursor-link": voter / "quepaxa-applied.v1",
            "key-link": voter / "wal/directory.key",
            "wal-link": voter / "wal",
            "root-link": replicas / "root_identity.checkpoint",
        }[fault]
        path.symlink_to(path.rename(tmp_path / "other"))
    else:
        (voter / fault).touch()
    capture = {}
    with pytest.raises(ValueError):
        initial_drill.stores(4, capture=capture)
    assert not capture and not initial_drill.wal_pins and not initial_drill.data_roots


def test_initial_cut_pins_the_target_roster_and_all_shards(initial_drill):
    drill = initial_drill
    capture = {}
    targets = drill.stores(4, capture=capture)
    pins = drill.wal_pins[4]
    assert capture == {
        "4": {str(g): data_cursor(g, 17 + i, 17) for i, g in enumerate(drill.groups)}
    }
    assert list(pins.encoded()) == ["13", "9", "25"]
    root = drill.storage.paths[4]
    pins.check(root, targets)
    # Rewrap changes the envelope without changing the initial cut.
    key = root / "replicas/group-25/node-4/wal/directory.key"
    key.write_bytes(b"rewrapped")
    pins.check(root, targets)
    for other in (targets[:-1], targets[::-1], drill.stores(5)):
        with pytest.raises(ValueError, match="rotation targets"):
            pins.check(root, other)


@pytest.mark.parametrize(
    "change", ["cursor", "root", "selector", "late-selector", "late-cursor"]
)
def test_stopped_wal_checks_the_last_shard_and_resamples(
    initial_drill, monkeypatch, change
):
    drill = initial_drill
    root = drill.storage.paths[4]
    targets = drill.stores(4)
    pins = drill.wal_pins[4]
    last = root / "replicas/group-25/node-4"
    cursor = last / "quepaxa-applied.v1"
    if change == "cursor":
        cursor.write_bytes(bytes.fromhex(data_cursor(25, 19, 18)))
    elif change == "root":
        (root / "replicas/root_identity.checkpoint").write_bytes(_root(5))
    elif change == "selector":
        select(last, selector_bytes(b"QWG3"))
    else:
        sample = local_wal.live_generation_checkpoint

        def publish_after_sample(voter, group, observed):
            result = sample(voter, group, observed)
            if voter == last:
                if change == "late-selector":
                    select(last, selector_bytes(b"QWG3"))
                else:
                    replacement = cursor.with_suffix(".new")
                    replacement.write_bytes(bytes.fromhex(data_cursor(25, 19, 18)))
                    replacement.replace(cursor)
            return result

        monkeypatch.setattr(
            local_wal, "live_generation_checkpoint", publish_after_sample
        )
    with pytest.raises(
        ValueError,
        match="WAL or root changed|generation or transfer|changed during sample",
    ):
        pins.check(root, targets)


def test_only_stopped_reads_pin_every_cursor_before_the_first_sample(
    initial_drill, monkeypatch
):
    drill = initial_drill
    root = drill.storage.paths[4]
    targets = drill.stores(4)
    pins = drill.wal_pins[4]
    last = root / "replicas/group-25/node-4/quepaxa-applied.v1"
    sample = local_wal.live_generation_checkpoint

    def replace_before_reading_last(voter, group, observed):
        if group == drill.groups[0]:
            # Keep the same bytes so only a generation pin detects publication.
            replacement = last.with_suffix(".new")
            replacement.write_bytes(last.read_bytes())
            replacement.replace(last)
        return sample(voter, group, observed)

    monkeypatch.setattr(
        local_wal, "live_generation_checkpoint", replace_before_reading_last
    )
    # Stopped readers now reject a changed generation at the cursor itself,
    # before reading its replacement or reaching the end-of-cut recheck.
    for check in (lambda: pins.check(root, targets), lambda: drill.stores(4)):
        with pytest.raises(ValueError, match="^pinned QuePaxa checkpoint changed$"):
            check()
    assert drill.wal_pins[4] == pins
    drill.api.processes[4] = object()
    assert drill.stores(4) == targets
    assert drill.wal_pins[4] == pins


@pytest.mark.parametrize("magic", [b"QPC3", b"QPC5", b"QPC7"])
def test_initial_journal_required_without_changing_restored_replay(magic):
    payload = magic + bytes.fromhex(data_cursor(13, 17, 9))[4:60]
    payload += (8).to_bytes(8, "big") + bytes(32)
    sample = {"4": {"13": (payload + blake3(payload).digest()).hex()}}
    general = JournalProgress({"13": Shard(13, 17)})
    assert general.sample(sample, {"13": ["4"]}) == {("4", "13"): 9}
    with pytest.raises(ValueError, match="settled QuePaxa checkpoint"):
        DataProgress({13: 17}).sample(sample, [4])


@pytest.mark.parametrize("fault", ["missing", "other-cut", "catalog"])
def test_replay_binds_only_data_restarts_to_their_initial_wals(fault):
    report = fleet_report("data", binary="ab" * 32)
    restart = report["rotation_restarts"][3 if fault == "catalog" else 0]
    if fault == "missing":
        del restart["initial_wals_sha256"]
    else:
        restart["initial_wals_sha256"] = report["rotation_restarts"][1][
            "initial_wals_sha256"
        ]
    restart["restart_sha256"] = local_fleet.restart_digest(
        restart, report["binary_sha256"]
    )
    with pytest.raises(ValueError, match="WAL pins|unexpected stopped voter binding"):
        local_fleet.verify_fleet(report, "data")


@pytest.mark.parametrize("changed", ["identity", "position", "missing"])
def test_copy_rejects_unrelated_recovery_evidence(initial_drill, changed):
    drill = initial_drill
    for node in local_voters.DATA:
        drill.stores(node)
    if changed == "position":
        cursor = drill.storage.paths[6] / "replicas/group-25/node-6/quepaxa-applied.v1"
        cursor.write_bytes(bytes.fromhex(data_cursor(25, 19, 18)))
        drill.stores(6)
    elif changed == "missing":
        del drill.wal_pins[6]
    report = fleet_report(
        "data",
        binary=drill.binary,
        sources=None if changed == "identity" else drill.sources,
    )
    with pytest.raises(
        ValueError,
        match="voter storage changed"
        if changed == "identity"
        else "offline WAL differs",
    ):
        drill.replace_volumes(report)


@pytest.mark.parametrize("change", ["source", "restored", None])
def test_stopped_wals_checked_before_capture_and_before_relaunch(
    initial_drill, monkeypatch, change
):
    drill = initial_drill
    report = fleet_report("data", binary=drill.binary, sources=drill.sources)
    for node in local_voters.DATA:
        drill.stores(node)
    copied, launches = [], []

    def substitute():
        select(
            drill.storage.paths[6] / "replicas/group-25/node-6", selector_bytes(b"QWG3")
        )

    def replace(bindings, *, verify_stopped):
        assert bindings == local_fleet.archive_bindings(report)
        verify_stopped()
        for node in drill.voters:
            path = drill.workspace / f"restored-{node}"
            drill.storage.paths[node] = shutil.copytree(drill.storage.paths[node], path)
            copied.append(node)
        if change == "restored":
            substitute()

    class ReachedLaunch(Exception):
        pass

    def launch(node, targets):
        launches.append(node)
        raise ReachedLaunch

    monkeypatch.setattr(drill.storage, "replace", replace, raising=False)
    monkeypatch.setattr(drill, "launch_cold", launch)
    if change == "source":
        substitute()
    if change:
        with pytest.raises(ValueError, match="generation or transfer"):
            drill.replace_volumes(report)
        assert not launches
    else:
        with pytest.raises(ReachedLaunch):
            drill.replace_volumes(report)
        assert launches == [drill.voters[0]]
    assert copied == ([] if change == "source" else list(drill.voters))
