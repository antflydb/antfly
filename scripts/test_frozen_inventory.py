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
from pathlib import Path
import shutil

import pytest

import collect_raft_snapshot_inventory as raft
import collect_quepaxa_data_inventory as quepaxa
from test_collect_raft_snapshot_inventory import enrolled_voter
from test_collect_quepaxa_data_inventory import replica, SCOPE, SHARDS


@pytest.fixture(params=["raft", "quepaxa"])
def voter(request, tmp_path):
    backend = request.param
    if backend == "raft":
        live = enrolled_voter(tmp_path)
        group = live[0].parent

        def collect():
            return raft.collect([live], tables=[(live[0], "table")])
    else:
        live = replica(tmp_path, 4)
        group = live[1] / "group-12"

        def collect():
            return quepaxa.collect(SCOPE, [4], SHARDS, [live])

    return backend, group, collect


def history(group):
    frozen = group / ("table-db.frozen-import-" + "ac" * 32)
    imported = shutil.copytree(group / "table-db", frozen)
    imported.with_name(imported.name + ".enrolled").touch()
    image = group / (frozen.name + ".generation-images") / ("bd" * 32)
    archive = group / "table-db" / ("frozen-archive-" + "ab" * 32)
    for path in (image, archive):
        path.mkdir(parents=True)
        (path / "manifest.bin").write_bytes(b"sealed")
        (path / "directory.key").write_bytes(path.name.encode())
    (image / "generation-image.json").touch()
    for path in (image, archive, frozen):
        path.with_name(path.name + ".lease").touch()
    return imported, image, archive


def test_history_inherits_physical_owner_and_profile(voter):
    backend, group, collect = voter
    primary = next(
        row["owner"]
        for row in collect()["copies"]
        if Path(row["path"]).parent == group / "table-db"
    )
    frozen, image, archive = history(group)
    prefix = f"antfly/{backend}/".encode()
    expected = hashlib.sha256(
        prefix + b"frozen-primary/v1\0" + primary.encode()
    ).hexdigest()
    journal = hashlib.sha256(
        prefix + b"change-journal/v1\0" + expected.encode()
    ).hexdigest()
    rows = collect()["copies"]
    assert len({row["ref"] for row in rows}) == len(rows)
    by_path = {Path(row["path"]): row for row in rows}
    for path in (image, archive, frozen, frozen / "change_journal"):
        envelope = path / "directory.key"
        row = by_path[envelope]
        assert row["owner"] == (journal if path.name == "change_journal" else expected)
        assert row["recovery_profile"] == "table"
        assert row["sha256"] == hashlib.sha256(envelope.read_bytes()).hexdigest()
        assert ("secondary_index_version" in row) == (path.name != "change_journal")
    assert by_path[frozen / "change_journal" / "wal/index"]["owner"] == journal


@pytest.mark.parametrize(
    "missing", ["marker", "journal", "image", "seal", "archive", "manifest", "wal"]
)
def test_incomplete_frozen_cut_blocks_collection(voter, missing):
    _, group, collect = voter
    frozen, image, archive = history(group)
    path = {
        "marker": frozen.with_name(frozen.name + ".enrolled"),
        "journal": frozen / "change_journal/directory.key",
        "image": image / "directory.key",
        "seal": image / "generation-image.json",
        "archive": archive / "directory.key",
        "manifest": archive / "manifest.bin",
        "wal": frozen / "change_journal/wal.protection",
    }[missing]
    path.unlink()
    with pytest.raises(ValueError):
        collect()


@pytest.mark.parametrize("change", ["late_import", "replaced_image"])
def test_recheck_retained_generation_after_index_scan(voter, monkeypatch, change):
    from collect_vector_inventory import ReplicaIndexes

    _, group, collect = voter
    if change == "replaced_image":
        _, image, _ = history(group)
    original = ReplicaIndexes.extend

    def mutate(*args, **kwargs):
        original(*args, **kwargs)
        if change == "late_import":
            history(group)
        else:
            seal = image / "generation-image.json"
            replacement = group / "replacement"
            replacement.write_bytes(seal.read_bytes())
            replacement.replace(seal)

    monkeypatch.setattr(ReplicaIndexes, "extend", mutate)
    with pytest.raises(ValueError, match="changed during collection"):
        collect()


@pytest.mark.parametrize("frozen", [False, True])
def test_staged_pair_keeps_its_physical_journal(voter, frozen):
    _, group, collect = voter
    source = history(group)[0] if frozen else group / "table-db"
    staged = shutil.copytree(
        source, source.with_name(source.name + ".restore-stage-1-a")
    )
    rows = {Path(row["path"]): row for row in collect()["copies"]}
    for relative in (
        "directory.key",
        "change_journal/directory.key",
        "change_journal/wal/index",
    ):
        assert rows[staged / relative]["owner"] == rows[source / relative]["owner"]
        assert rows[staged / relative]["ref"] != rows[source / relative]["ref"]
    assert rows[staged / "change_journal/wal/index"]["envelope"] == str(
        staged / "change_journal/directory.key"
    )
    (staged / "change_journal/directory.key").unlink()
    with pytest.raises(ValueError):
        collect()


def test_sealed_checkpoint_indexes_require_their_own_envelope(voter):
    from recovery.evidence import enrollment_envelopes
    from recovery.index_controls import index_primary, secondary_envelopes

    _, group, collect = voter
    frozen, image, archive = history(group)
    for primary in (frozen, image, archive):
        (primary / "index_repair.checkpoint").write_bytes(b"repair")
    rows = {Path(row["path"]): row for row in collect()["copies"]}
    for primary in (frozen, image, archive):
        key = primary / "directory.key"
        repair = primary / "index_repair.checkpoint"
        lane = primary / "indexes/graph/forward"
        assert rows[repair]["envelope"] == str(key)
        assert rows[repair]["owner"] == rows[key]["owner"]
        assert enrollment_envelopes(lane / "wal.protection") == (key,)
        assert secondary_envelopes(lane / "manifest.bin") == (key,)
        assert secondary_envelopes(repair) == (key,)
        # Omitting the coverage declaration cannot hide a physical root.
        assert index_primary({"format": "directory_key"}, key) == primary
