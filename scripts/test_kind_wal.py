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

"""Run the generated pod checks against small, local synthetic mounts."""

import shutil
import subprocess
import zlib

import pytest
from blake3 import blake3

import kind_encrypted_data as data
from recovery import kind
from recovery.kind_receipts import DataProgress
from recovery.quepaxa import DataProgress as JournalProgress, Shard
from recovery.quepaxa_journals import SELECTOR_NAME, TRANSFER_NAMES
from test_kind_recovery import data_cursor, fleet_report
from test_quepaxa_journals import select, selector_bytes


def _root(node):
    raw = b"AFROOTI1" + (1).to_bytes(4, "little") + bytes([node]) * 16
    return raw + zlib.crc32(raw).to_bytes(4, "little")


def _execute(tmp_path, script, *, prefix="", check=True):
    if not shutil.which("sha256sum"):
        prefix = 'sha256sum() { shasum -a 256 "$@"; }\n' + prefix
    local = (
        script.replace("/disk/replicas/", "replicas/")
        .replace("/old/", "old/")
        .replace("/current/", "current/")
    )
    return subprocess.run(
        ["sh", "-ec", prefix + "\n" + local],
        cwd=tmp_path,
        text=True,
        capture_output=True,
        check=check,
        timeout=10,
    )


@pytest.fixture
def initial_drill(monkeypatch, tmp_path):
    drill = data.DataDrill("unused", "fixture", "fixture")
    drill.groups = (13, 9, 25)
    root = tmp_path / "replicas"
    root.mkdir()
    (root / "root_identity.checkpoint").write_bytes(_root(4))
    for i, group in enumerate(drill.groups):
        voter = root / f"group-{group}/node-4"
        (voter / "wal").mkdir(parents=True)
        (voter / "wal/directory.key").write_bytes(b"original")
        (voter / "quepaxa-applied.v1").write_bytes(
            bytes.fromhex(data_cursor(group, 17 + i, 17))
        )

    def local(command):
        assert command[-6:-1] == ["exec", "voter-4", "--", "sh", "-ec"]
        return _execute(tmp_path, command[-1]).stdout

    monkeypatch.setattr(data, "run", local)
    monkeypatch.setattr(data, "CLI", "mock_antfly")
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
        "history",
        "retired",
        *sorted(TRANSFER_NAMES),
    ],
)
def test_kind_never_falls_back_to_an_initial_cursor(initial_drill, tmp_path, fault):
    voter = tmp_path / "replicas/group-25/node-4"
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
        (voter.parent.parent / "quepaxa-history-archives/other/.pending-25-1").mkdir(
            parents=True
        )
    elif fault == "retired":
        (voter / ("quepaxa-retired-wal-" + "01" * 32)).mkdir()
    elif fault == "learner":
        (voter.parent / ("node-5-learner-" + "ab" * 32 + ".snapshot")).touch()
    elif fault == "learner-partial":
        (voter.parent / "node-4-learner.partial").touch()
    elif fault.endswith("-link"):
        path = (
            voter
            / {
                "cursor-link": "quepaxa-applied.v1",
                "key-link": "wal/directory.key",
                "wal-link": "wal",
            }[fault]
        )
        path.symlink_to(path.rename(tmp_path / "other"))
    else:
        (voter / fault).touch()
    capture = {}
    with pytest.raises(subprocess.CalledProcessError) as rejected:
        initial_drill.stores(4, capture=capture)
    assert rejected.value.returncode == 45 and not rejected.value.stdout
    assert not capture and not initial_drill.wal_pins


@pytest.mark.parametrize("phase", [0, 1, 2], ids=["prepare", "interrupt", "resume"])
@pytest.mark.parametrize(
    "change", ["cursor", "root", "selector", "late-selector", None]
)
def test_kind_rotation_pins_every_shard_before_writes(
    initial_drill, tmp_path, phase, change
):
    drill = initial_drill
    drill.targets = drill.stores(4)
    with pytest.raises(ValueError, match="WAL pins"):
        kind.rotation_scripts("mock_antfly", drill.targets)
    script = drill.rotation(4)[phase]
    for role, path, _ in drill.targets:
        store = tmp_path / "replicas" / path
        (store / "wal").mkdir(parents=True, exist_ok=True)
        (store / "wal/index").touch()
        (store / "wal.protection").touch()
        for ring in ("old", "current"):
            (tmp_path / ring).mkdir(exist_ok=True)
            (tmp_path / ring / role).write_text("fixture")
    # Mutate the last journal even though interruption only rewrites the
    # first store. Publishing during preflight must stop all writes too.
    last = tmp_path / "replicas/group-25/node-4"
    if change == "cursor":
        (last / "quepaxa-applied.v1").write_bytes(
            bytes.fromhex(data_cursor(25, 19, 18))
        )
    elif change == "root":
        (tmp_path / "replicas/root_identity.checkpoint").write_bytes(_root(5))
    elif change == "selector":
        select(last, selector_bytes(b"QWG3"))
    elif change == "late-selector":
        (tmp_path / "publish").touch()
    cli = """mock_antfly() {
        case "$2" in
            verify-directory-key)
                if test -e publish; then touch replicas/group-25/node-4/quepaxa-voter-wal.v1; fi
                if test -e "${3%/*}/rotated" && test "${5%/*}" = old; then
                    echo 'antfly storage: denied (error.Unavailable)' >&2
                    return 1
                fi ;;
            verify-directory-manifest) ;;
            rewrap-directory-primary)
                touch "$3/rotated"
                echo "$3" >> writes ;;
            *) return 71 ;;
        esac
    }"""
    result = _execute(tmp_path, script, prefix=cli, check=False)
    writes = tmp_path / "writes"
    if change:
        assert result.returncode == 45 and not writes.exists(), result.stderr
    else:
        assert result.returncode == 0, result.stderr
        count = len(writes.read_text().splitlines()) if writes.exists() else 0
        assert count == (0, 1, len(drill.targets))[phase]


@pytest.mark.parametrize("magic", [b"QPC3", b"QPC5", b"QPC7"])
def test_kind_requires_initial_journal_without_changing_restored_replay(magic):
    payload = magic + bytes.fromhex(data_cursor(13, 17, 9))[4:60]
    payload += (8).to_bytes(8, "big") + bytes(32)
    sample = {"4": {"13": (payload + blake3(payload).digest()).hex()}}
    general = JournalProgress({"13": Shard(13, 17)})
    assert general.sample(sample, {"13": ["4"]}) == {("4", "13"): 9}
    with pytest.raises(ValueError, match="settled QuePaxa checkpoint"):
        DataProgress({13: 17}).sample(sample, [4])


@pytest.mark.parametrize("fault", ["missing", "other-cut", "catalog"])
def test_kind_replay_binds_only_data_restarts_to_their_initial_wals(fault):
    report = fleet_report("kind-data-rotation", shards=3)
    restart = report["rotation_restarts"][3 if fault == "catalog" else 0]
    if fault == "missing":
        del restart["initial_wals_sha256"]
    else:
        restart["initial_wals_sha256"] = report["rotation_restarts"][1][
            "initial_wals_sha256"
        ]
    restart["rotation_receipts_sha256"] = kind.rotation_receipt_digest(
        report["rotations"] + report["catalog_rotations"],
        restart,
        report["binary_sha256"],
    )
    with pytest.raises(ValueError, match="WAL pins|catalog restart"):
        kind.qualify_report(report, report["binary_sha256"], shards=3)


@pytest.mark.parametrize("change", ["source", "restored", None])
def test_kind_volume_cut_before_delete_and_before_restart(
    monkeypatch, tmp_path, change
):
    pytest.importorskip("cryptography")
    import kind_encrypted_volumes as volumes
    from test_kind_volumes import capture_sources

    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    report, originals = capture_sources(drill)
    replicas = tmp_path / "replicas"
    copies = {n: (f"new-pvc-{n}", f"new-pv-{n}") for n in originals}
    for n, (uid, name) in copies.items():
        drill.volume_history[name] = volumes.VolumeIdentity(
            n, uid, f"id-{name}", f"/new/{n}"
        )
    checks, deleted, feeds = [], [], []

    def run(args):
        command = args[len(drill.kube) :]
        if command[:2] == ["get", "pods"]:
            return '{"items":[]}'
        if command[:2] == ["delete", "pod"]:
            return ""
        _, pod, *shell = command
        assert pod.startswith("copy-") and shell[:-1] == ["--", "sh", "-ec"]
        node = int(pod.removeprefix("copy-"))
        phase = "restored" if deleted else "source"
        if phase == "restored":
            assert len(feeds) == 2 * len(copies)
        checks.append((phase, node))
        pin = drill.wal_pins[node]
        voter = replicas / f"group-17/node-{node}"
        (voter / "wal").mkdir(parents=True, exist_ok=True)
        (voter / "wal/directory.key").write_bytes(b"rewrapped")
        (replicas / "root_identity.checkpoint").write_bytes(pin.root)
        (voter / "quepaxa-applied.v1").write_bytes(pin.cursors[0][1])
        if node == 6 and change == phase:
            select(voter, selector_bytes(b"QWG3"))
        return _execute(tmp_path, shell[-1]).stdout

    monkeypatch.setattr(volumes, "run", run)
    monkeypatch.setattr(
        volumes, "delete_resource", lambda *args: deleted.append(args[-1])
    )
    monkeypatch.setattr(volumes, "feed_archive", lambda cmd, reader: feeds.append(cmd))
    monkeypatch.setattr(
        drill, "bound_volumes", lambda: copies if deleted else originals
    )
    monkeypatch.setattr(drill, "disconnect", lambda node: None)
    monkeypatch.setattr(drill, "create", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        drill, "helpers", lambda capture: [f"copy-{n}" for n in originals]
    )
    monkeypatch.setattr(drill, "archive", lambda node: (b"copy" for _ in range(1)))
    if change:
        with pytest.raises(subprocess.CalledProcessError) as error:
            drill.replace_volumes(tmp_path, report)
        assert error.value.returncode == 45
    else:
        assert len(drill.replace_volumes(tmp_path, report)) == 6
    phases = ["source"] if change == "source" else ["source", "restored"]
    assert checks == [(phase, n) for phase in phases for n in data.DATA]
    assert len(deleted) == (0 if change == "source" else 6)
