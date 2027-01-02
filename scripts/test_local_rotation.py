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

"""Stopped-voter process and receipt checks, including the packaged CLI."""

import copy
import hashlib
import json
import os
import sys
import zlib
from dataclasses import dataclass
from pathlib import Path

import pytest
from recovery import local_rotation as rotation
from recovery.evidence import VerificationError
from recovery.local_wal import sample_initial_wals
from recovery.quepaxa import Shard, catalog_targets, data_directories

# Keep the supervisor, independent worker interpreters, inventory, CLI arguments,
# and diagnostics real. Only the offline fixtures replace the storage executable.
_CLI = r"""
import hashlib
import json
import os
import sys
from pathlib import Path

def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()

home = Path(__file__).parent
_, storage, command, *args = sys.argv
assert storage == "storage"
if command == "verify-directory-manifest":
    source, envelope, owner, ring, kind, manifest, sequence = args
    assert manifest == sequence == "0"
elif command == "rewrap-directory-primary":
    path, owner, ring, successor = args
    envelope = Path(path) / "directory.key"
else:
    assert command == "verify-directory-key"
    envelope, owner, ring = args
envelope = Path(envelope)
record = json.loads(envelope.read_bytes())
assert owner == record["owner"]
key = json.loads(Path(ring).read_bytes())["active"]
with (home / "calls").open("a") as calls:
    print(os.getppid(), command, record["id"], key, file=calls)
if key != record["key"]:
    if (home / "old-key-accepted").exists():
        sys.exit(0)
    print("antfly storage: denied (error.Unavailable)", file=sys.stderr)
    if (home / "bad-denial").exists():
        print("antfly storage: broken file (error.EndOfStream)", file=sys.stderr)
    sys.exit(1)
if command == "rewrap-directory-primary":
    record["key"] = json.loads(Path(successor).read_bytes())["active"]
    assert record["key"].endswith("-2")
    new = envelope.with_suffix(".new")
    new.write_text(json.dumps(record))
    new.replace(envelope)
    if (home / "change-control").exists():
        (envelope.parent / "wal/index").write_bytes(b"x"*68)
    if (home / "move-wal").exists():
        (home / "disk/replicas/cursor").write_text("advanced")
    if (home / "omit-publication").exists() and record["key"] == "3-metadata-2":
        record["key"] = key
        envelope.write_text(json.dumps(record))
    print("this command's stdout must never establish the successor")
elif command == "verify-directory-manifest":
    print(json.dumps(dict(format="directory_manifest_artifact", kind=kind, manifest_id=0,
        sequence=0, aes256_gcm_frames=0, sha256=sha256(Path(source)),
        envelope_sha256=sha256(envelope))))
else:
    print(json.dumps(dict(format="directory_key", store_id=record["id"], sha256=sha256(envelope),
        size_bytes=envelope.stat().st_size, index_format="graph" if "table-db" in envelope.parts else "primary",
        required_wal_cipher="aes256-gcm",
        envelope_cipher="aes256-gcm", wrapping_key_id=key,
        key_dependency=dict(version=1, role="directory", scope="antfly/directory-primary-key/v1",
            member=owner, revision=1, key_reference=key, key_version=None, cipher="aes256-gcm",
            recovery="cold_reopen_and_read"))))
"""


@dataclass(frozen=True)
class Pins:
    cursor: str = "stopped"

    def encoded(self):
        return {"7": self.cursor}

    def check(self, root, targets):
        if (root / "replicas/cursor").read_text() != self.cursor:
            raise ValueError("WAL advanced")


def _fixture(tmp_path, *, voter=3, targets=None):
    binary = tmp_path / "antfly"
    binary.write_text(f"#!{Path(sys.executable).resolve()}\n" + _CLI)
    binary.chmod(0o700)
    if targets is None:
        targets = catalog_targets(voter, "ab" * 32)
    root, rings = tmp_path / "disk", tmp_path / "rings"
    for index, (role, suffix, owner) in enumerate(targets, 1):
        store = root / "replicas" / suffix
        (store / "wal").mkdir(parents=True)
        (store / "directory.key").write_text(
            json.dumps(
                {"owner": owner, "id": f"{index:032x}", "key": f"{voter}-{role}-1"}
            )
        )
        (store / "wal.protection").write_bytes(b"p" * 64)
        (store / "wal/index").write_bytes(bytes([index]) * 68)
        for version in ("1", "2"):
            path = rings / version / role
            path.parent.mkdir(parents=True, exist_ok=True)
            key = f"{voter}-{role}-{version}"
            path.write_text(
                json.dumps(
                    {
                        "active": key,
                        "keys": [
                            {"id": key, "key": hashlib.sha256(key.encode()).hexdigest()}
                        ],
                    }
                )
            )
            path.chmod(0o600)
    (root / "replicas/cursor").write_text("stopped")
    checkpoint = tmp_path / "private/rotation.json"
    checkpoint.parent.mkdir(mode=0o700)
    return binary, root, rings, voter, targets, checkpoint


def _calls(home):
    return [line.split() for line in (home / "calls").read_text().splitlines()]


@pytest.fixture(scope="module")
def completed(tmp_path_factory):
    args = _fixture(tmp_path_factory.mktemp("local-rotation"))
    receipts, progress = rotation.rotate(*args, wal_pins=Pins())
    return args, receipts, progress, hashlib.sha256(args[0].read_bytes()).hexdigest()


def test_actual_worker_stops_and_published_recovery(completed):
    args, rows, progress, binary = completed
    cli, _, rings, voter, targets, checkpoint = args
    assert progress["worker_stops"] == ["checkpointed", "rewrapped", "published"]
    assert (
        progress["checkpoint_sha256"]
        == hashlib.sha256(checkpoint.read_bytes()).hexdigest()
    )
    assert not checkpoint.stat().st_mode & 0o077
    calls = _calls(cli.parent)
    writes = [call for call in calls if call[1] == "rewrap-directory-primary"]
    assert [call[3] for call in writes] == ["3-wal-1", "3-metadata-1"]
    # Each worker was actually replaced. The final reader has no worker memory.
    workers = [calls[0][0], writes[0][0], writes[1][0], str(os.getpid())]
    assert len(set(workers)) == 4
    assert all(call[0] == workers[3] for call in calls[calls.index(writes[-1]) + 1 :])
    assert {row["store"] for row in rows} == {target.path for target in targets}
    assert all(row["old_key_rejected"] is True for row in rows)
    public = json.dumps([rows, progress])
    assert str(cli.parent) not in public
    for ring in rings.glob("*/*"):
        secret = json.loads(ring.read_bytes())["keys"][0]["key"]
        assert secret not in public and secret not in checkpoint.read_text()
    rotation.verify_progress(
        json.loads(json.dumps(progress)), rows[::-1], binary, voter
    )


@pytest.mark.parametrize(
    "change",
    [
        "candidate",
        "voter",
        "checkpoint",
        "stops",
        "missing",
        "same-store",
        "old-key",
        "owner",
        "successor",
        "controls",
        "predecessor",
        "duplicate",
        "foreign-field",
    ],
)
def test_offline_progress_rejects_unrelated_receipts(completed, change):
    _, original, progress, binary = completed
    rows, progress = copy.deepcopy((original, progress))
    voter = 3
    if change == "candidate":
        binary = "e" * 64
    elif change == "voter":
        voter = 4
    elif change == "checkpoint":
        progress["checkpoint_sha256"] = "a" * 64
    elif change == "stops":
        progress["worker_stops"].reverse()
    elif change == "missing":
        rows.pop()
    elif change == "same-store":
        rows[1]["store_id"] = rows[0]["store_id"]
    elif change == "old-key":
        rows[0]["old_key_rejected"] = False
    elif change == "owner":
        rows[0]["key_dependency"]["member"] = "different"
    elif change == "successor":
        rows[0]["envelope_sha256"] = "a" * 64
    elif change == "controls":
        rows[0]["wal_controls"]["wal_current"] = "a" * 64
    elif change == "predecessor":
        progress["predecessors"]["wal"]["key"]["sha256"] = "f" * 64
    elif change == "duplicate":
        rows.append(rows[0])
    elif change == "foreign-field":
        progress["ignored"] = True
    with pytest.raises(ValueError):
        rotation.verify_progress(progress, rows, binary, voter)


@pytest.mark.parametrize("identity", ["store", "envelope"])
def test_fleet_conflict_precedes_rewrap_even_on_resume(tmp_path, identity):
    args = _fixture(tmp_path)
    # A conflict on the last store must prevent a write to the first.
    paths = [args[1] / "replicas" / store / "directory.key" for _, store, _ in args[4]]
    originals = [path.read_bytes() for path in paths]
    last = originals[-1]
    value = (
        json.loads(last)["id"]
        if identity == "store"
        else hashlib.sha256(last).hexdigest()
    )
    for _ in range(2):
        with pytest.raises(ValueError, match="reused " + identity):
            rotation.rotate(*args, reserved={(identity, value)})
        assert args[-1].is_file()
        assert [path.read_bytes() for path in paths] == originals
        assert not any(
            call[1] == "rewrap-directory-primary" for call in _calls(tmp_path)
        )


def test_resume_without_rewrapping_and_cold_controls(tmp_path):
    args = _fixture(tmp_path)
    _, root, _, _, _, checkpoint = args
    rows, progress = rotation.rotate(*args, wal_pins=Pins())
    generation = checkpoint.stat().st_ino
    assert rotation.rotate(*args, wal_pins=Pins()) == (rows, progress)
    assert checkpoint.stat().st_ino == generation
    assert sum(call[1] == "rewrap-directory-primary" for call in _calls(tmp_path)) == 2
    store = root / "replicas/wal"
    (store / "wal/index").write_bytes(b"c" * 68)
    (store / "wal/replay.index").write_bytes(b"r" * 84)
    rotation.verify_controls(*args[:-1], rows)
    path = store / "directory.key"
    path.write_bytes(path.read_bytes() + b" ")
    with pytest.raises(ValueError, match="cold envelope"):
        rotation.verify_controls(*args[:-1], rows)


@pytest.mark.parametrize(
    "fault", ["bad-denial", "old-key-accepted", "change-control", "move-wal"]
)
def test_resume_preflights_every_store_before_writing_again(tmp_path, fault):
    args = _fixture(tmp_path)
    (tmp_path / fault).touch()
    with pytest.raises((RuntimeError, ValueError, VerificationError)):
        rotation.rotate(*args, wal_pins=Pins())
    writes = [
        call for call in _calls(tmp_path) if call[1] == "rewrap-directory-primary"
    ]
    assert [call[3] for call in writes] == ["3-wal-1"]


def test_worker_exit_cannot_certify_unpublished_successor(tmp_path):
    args = _fixture(tmp_path)
    (tmp_path / "omit-publication").touch()
    with pytest.raises(ValueError, match="unpublished successor"):
        rotation.rotate(*args)


@pytest.mark.parametrize("fault", ["same-key", "unplanned", "linked", "missing-pins"])
def test_invalid_inputs_do_not_reach_cli(tmp_path, fault):
    cli, root, rings, voter, targets, checkpoint = _fixture(tmp_path)
    if fault == "same-key":
        path = rings / "2/wal"
        ring = json.loads(path.read_bytes())
        ring["keys"][0]["key"] = json.loads((rings / "1/wal").read_bytes())["keys"][0][
            "key"
        ]
        path.write_text(json.dumps(ring))
    elif fault == "unplanned":
        (root / "replicas/directory.key").write_bytes(b"unexpected")
    elif fault == "linked":
        (root / "replicas/link").symlink_to("wal")
    elif fault == "missing-pins":
        (root / "replicas/wal").rename(root / "replicas/group-1")
        targets[0] = targets[0]._replace(path="group-1")
    with pytest.raises(ValueError):
        rotation.rotate(cli, root, rings, voter, targets, checkpoint)
    assert not (tmp_path / "calls").exists()
    assert not checkpoint.exists()


def test_data_voter_uses_the_pinned_wal_and_both_table_enrollments(tmp_path):
    blake3 = pytest.importorskip("blake3").blake3
    incarnation, root_id = "ac" * 32, "bc" * 16
    targets = data_directories(4, incarnation, root_id, [Shard(12, 7)])
    args = _fixture(tmp_path, voter=4, targets=targets)
    _, root, _, _, _, _ = args
    replicas = root / "replicas"
    identity = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes.fromhex(root_id)
    (replicas / "root_identity.checkpoint").write_bytes(
        identity + zlib.crc32(identity).to_bytes(4, "little")
    )
    body = b"QPC6" + b"".join(i.to_bytes(8, "little") for i in (12, 7, 5)) + bytes(32)
    cursor = replicas / "group-12/node-4/quepaxa-applied.v1"
    cursor.write_bytes(body + blake3(body).digest())
    pins = sample_initial_wals(root, 4, [12], incarnation)
    rows, _ = rotation.rotate(*args, wal_pins=pins)
    assert len(rows) == len(targets) == 6
    assert {r["store"] for r in rows if r["index_format"] == "graph"} == {
        "group-12/table-db",
        "group-12/table-db/change_journal",
    }
    assert len([r for r in _calls(tmp_path) if r[1] == "rewrap-directory-primary"]) == 6
    assert sample_initial_wals(root, 4, [12], incarnation) == pins


def test_recover_an_interrupted_controller_and_reject_changed_checkpoint(tmp_path):
    args = _fixture(tmp_path)
    *_, checkpoint = args
    denial = tmp_path / "bad-denial"
    denial.touch()
    with pytest.raises(RuntimeError, match="published"):
        rotation.rotate(*args)
    original = checkpoint.read_bytes()
    denial.unlink()
    rows, progress = rotation.rotate(*args)
    assert len(rows) == 2
    assert progress["checkpoint_sha256"] == hashlib.sha256(original).hexdigest()
    assert [r[3] for r in _calls(tmp_path) if r[1] == "rewrap-directory-primary"] == [
        "3-wal-1",
        "3-metadata-1",
    ]
    image = progress["predecessors"]["wal"]["key"]["sha256"]
    checkpoint.write_bytes(original.replace(image.encode(), b"0" * 63 + b"1"))
    before = _calls(tmp_path)
    with pytest.raises(ValueError, match="checkpoint differs"):
        rotation.rotate(*args)
    assert before == _calls(tmp_path)


def test_rotation_authenticates_real_controls_across_interruption(
    tmp_path, monkeypatch
):
    """Swap real controls on each side of the durable first rewrap."""
    if not os.environ.get("ANTFLY_BIN") or not os.environ.get("ANTFLY_LIBRARY"):
        pytest.skip("requires packaged CLI and embedded library")

    monkeypatch.syspath_prepend(
        str(Path(__file__).resolve().parents[1] / "py/packages/embedded/src")
    )
    import antfly_embedded as af
    from recovery.authority import digest_pinned, pin_file
    from recovery.local_voters import keyring, write_file

    af.validate_abi()
    assert os.path.samefile(af._ffi.get_lib()._name, os.environ["ANTFLY_LIBRARY"])
    binary = Path(os.environ["ANTFLY_BIN"]).resolve(strict=True)
    candidate = digest_pinned(pin_file(binary))
    home = tmp_path.resolve()
    root, rings = home / "voter-4", home / "keys-4"
    replicas = root / "replicas"
    replicas.mkdir(parents=True)
    checkpoint = home / "private/rotation.json"
    checkpoint.parent.mkdir(mode=0o700)
    targets = [("primary", name, name) for name in ("first", "last")]
    args = binary, root, rings, 4, targets, checkpoint
    for generation in ("1", "2"):
        directory = rings / generation
        directory.mkdir(mode=0o700, parents=True)
        write_file(directory / "primary", keyring(f"4-primary-{generation}"))

    def database(name, owner, generation):
        return af.open(
            replicas / name,
            storage=af.Storage.DIRECTORY,
            directory_owner=owner,
            directory_keyring=rings / generation / "primary",
        )

    for _, name, owner in targets:
        with database(name, owner, "1") as db:
            db.batch(
                [af.WriteIntent(key="row", value=json.dumps({"store": name}).encode())],
                timestamp=1,
            )

    def envelopes():
        return [
            (replicas / name / "directory.key").read_bytes() for _, name, _ in targets
        ]

    # The preflight must reject another store's authentic WAL index without
    # publishing an inventory or changing either key.
    original = envelopes()
    last = replicas / "last/wal/index"
    good = last.read_bytes()
    foreign = (replicas / "first/wal/index").read_bytes()
    assert good != foreign
    last.write_bytes(foreign)
    with pytest.raises(RuntimeError, match="missed checkpointed boundary"):
        rotation.rotate(*args)
    assert not checkpoint.exists() and envelopes() == original
    last.write_bytes(good)

    # Inject changes only in the supervisor, after the real worker exited.
    # Each future worker must authenticate the entire cut before continuing.
    def reject_after(boundary, path, content, next_boundary):
        interrupt = rotation._interrupt

        def interrupt_and_replace(plan, checkpoint, approved, cut, **kwargs):
            interrupt(plan, checkpoint, approved, cut, **kwargs)
            if cut == boundary:
                path.write_bytes(content)

        with monkeypatch.context() as patch:
            patch.setattr(rotation, "_interrupt", interrupt_and_replace)
            with pytest.raises(RuntimeError, match=f"missed {next_boundary} boundary"):
                rotation.rotate(*args)

    reject_after("checkpointed", last, foreign, "rewrapped")
    assert checkpoint.is_file() and envelopes() == original
    saved = checkpoint.read_bytes()
    last.write_bytes(good)

    first = replicas / "first/wal.protection"
    marker = first.read_bytes()
    other = (replicas / "last/wal.protection").read_bytes()
    assert marker != other
    reject_after("rewrapped", first, other, "published")
    cut = envelopes()
    assert cut[0] != original[0] and cut[1] == original[1]
    first.write_bytes(marker)

    rows, progress = rotation.rotate(*args)
    final = envelopes()
    assert len(rows) == 2 and all(row["old_key_rejected"] is True for row in rows)
    assert final[0] == cut[0] and final[1] != original[1]
    assert progress["checkpoint_sha256"] == hashlib.sha256(saved).hexdigest()
    rotation.verify_progress(progress, rows, candidate, 4)
    assert rotation.rotate(*args) == (rows, progress)
    assert checkpoint.read_bytes() == saved and envelopes() == final
    for _, name, owner in targets:
        with database(name, owner, "2") as db:
            assert db.lookup("row") == {"store": name}
    rotation.verify_controls(*args[:-1], rows)
