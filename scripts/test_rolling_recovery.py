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

"""Consistency between rolling recovery evidence and pinned checkpoints."""

from copy import deepcopy

import pytest

from recovery.rolling import digest, require_continuation, rotation_step, voter_rows


ORDER = ["a", "b", "c"]
RECOVERY = {
    "roster": [
        {
            "cluster": "primary",
            "voter": voter,
            "rollout": "rotation-7",
            "scope_id": voter,
            "stores": {voter: "successor"},
        }
        for voter in ORDER
    ],
    "rolling": {
        "primary": {
            "order": ORDER,
            "membership_sha256": digest(ORDER),
            "groups": {"data": {"voters": ORDER, "quorum": 2}},
        }
    },
}


def checkpoint(count, final=False):
    receipts = [digest(voter) for voter in ORDER[:count]]
    reads = digest("verified") if final else None
    report = digest([receipts, reads])
    step = rotation_step(
        "primary",
        RECOVERY["rolling"]["primary"],
        voter_rows(RECOVERY["roster"], observed=False, rolling=True),
        receipts,
        reads,
    )
    return {
        "version": 3,
        "retirement_blockers": {"keys": {}, "archive_ciphers": {}},
        "status": "rotation_progress",
        "rotation_sha256": digest(RECOVERY),
        "plan_sha256": digest([RECOVERY, report]),
        "report_sha256": report,
        "voter_key_index": {},
        "retained_dependency": False,
        "clusters": {"primary": step},
    }


@pytest.mark.parametrize("count", [0, 1, 2, 3])
def test_resume_requires_new_pins_for_restarts_and_final_reads(count):
    previous = checkpoint(count)
    current = checkpoint(3, final=True)
    require_continuation(previous, current, RECOVERY)
    for pin in ("report_sha256", "plan_sha256"):
        stale = deepcopy(previous)
        stale[pin] = current[pin]
        with pytest.raises(ValueError, match="rolling checkpoint"):
            require_continuation(stale, current, RECOVERY)


def test_retry_preserves_verified_cut_across_reencoding():
    previous = checkpoint(2)
    current = deepcopy(previous)
    require_continuation(previous, current, RECOVERY)
    current["plan_sha256"] = digest("reformatted plan")
    require_continuation(previous, current, RECOVERY)
    current["report_sha256"] = digest("reformatted voter report")
    require_continuation(previous, current, RECOVERY)


def test_retry_checkpoint_revalidates_ambiguous_publication(
    tmp_path, monkeypatch, capsys
):
    import verify_key_retirement_evidence as cli
    from recovery import rolling

    path = tmp_path / "progress"
    current = checkpoint(2)
    args = ["--rotation-progress", "--checkpoint-out", str(path), "plan"]
    monkeypatch.setattr(cli, "reconcile", lambda *a, **kw: current)

    sync = rolling.os.fsync
    synced = []

    def fail_directory(fd):
        if synced:
            raise OSError("directory sync failed")
        sync(fd)
        synced.append(fd)

    with monkeypatch.context() as faults:
        faults.setattr(rolling.os, "fsync", fail_directory)
        assert cli.main(args) == 2
    original = path.stat()
    capsys.readouterr()

    assert cli.main(["--retry-checkpoint", *args]) == 3
    assert capsys.readouterr().out == path.read_text()
    assert original.st_ino == path.stat().st_ino
    assert cli.main(args) == 2
    assert cli.main(["--retry-checkpoint", "--resume-from", str(path), *args]) == 2
    assert cli.main(["--rotation-progress", "--retry-checkpoint", "plan"]) == 2
    current = checkpoint(3)
    assert cli.main(["--retry-checkpoint", *args]) == 2
    assert path.stat().st_ino == original.st_ino


@pytest.mark.parametrize(
    "fault", ["changed", "perms", "symlink", "alias", "directory", "swap"]
)
def test_retry_rejects_untrusted_or_changed_checkpoint(tmp_path, monkeypatch, fault):
    from recovery import rolling

    output = tmp_path / "checkpoint"
    peer = tmp_path / "other"
    current = checkpoint(1)
    rolling.publish_checkpoint(output, current, retry=True)
    if fault == "changed":
        output.write_bytes(output.read_bytes().replace(b"successor", b"different"))
    elif fault == "perms":
        output.chmod(0o644)
    elif fault == "symlink":
        output.rename(peer)
        output.symlink_to(peer)
    elif fault == "alias":
        peer.hardlink_to(output)
    elif fault == "directory":
        output.unlink()
        output.mkdir()
    elif fault == "swap":
        rolling.publish_checkpoint(peer, checkpoint(2))
        sync = rolling.os.fsync

        def replace(fd):
            sync(fd)
            if peer.exists():
                peer.replace(output)

        monkeypatch.setattr(rolling.os, "fsync", replace)

    with pytest.raises(ValueError, match="checkpoint"):
        rolling.publish_checkpoint(output, current, retry=True)
    assert not list(tmp_path.glob(".rotation-*"))


@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize(
    "change", ["replace", "redirect", "permissions", "alias", "rewrite"]
)
def test_rotation_checkpoint_must_survive_directory_sync(
    tmp_path, monkeypatch, retry, change
):
    from recovery import rolling

    root = tmp_path / "operator"
    root.mkdir()
    output = root / "progress"
    current = checkpoint(1)
    if retry:
        rolling.publish_checkpoint(output, current)
    peer = tmp_path / "same-progress"
    rolling.publish_checkpoint(peer, current)
    sync = rolling.os.fsync

    def change_publication(fd):
        sync(fd)
        if not rolling.stat.S_ISDIR(rolling.os.fstat(fd).st_mode):
            return
        if change == "replace":
            peer.replace(output)
        elif change == "redirect":
            root.rename(tmp_path / "previous")
            root.mkdir()
            peer.replace(output)
        elif change == "permissions":
            output.chmod(0o644)
        elif change == "alias":
            (tmp_path / "alias").hardlink_to(output)
        else:
            output.write_bytes(b"other checkpoint")

    monkeypatch.setattr(rolling.os, "fsync", change_publication)
    with pytest.raises(ValueError, match="checkpoint"):
        rolling.publish_checkpoint(output, current, retry=retry)
    assert output.exists()
    assert not list(tmp_path.rglob(".rotation-*"))


def test_joint_membership_requires_both_majorities_before_advancing():
    from recovery.rolling import check_rolling_recovery, timestamp

    voters = list("abcde")
    outgoing = dict(voters=list("abc"), quorum=2)
    group = dict(voters=list("cde"), quorum=2, outgoing=outgoing)
    pin = dict(order=voters, membership_sha256=digest(group), groups=dict(data=group))
    planned = {
        ("primary", v): dict(rollout="upgrade", scope_id=v, stores={v: "new"})
        for v in voters
    }
    restart = dict(
        membership_sha256=pin["membership_sha256"],
        ready_before=voters,
        ready_after=voters,
        ready_during=list("bcde"),
        started_at="2026-01-01T00:01:00Z",
        available_keys=["new"],
    )
    row = dict(scope_id="a", restart=restart, recovered_at="2026-01-01T00:02:00Z")

    def check():
        return check_rolling_recovery(
            {"primary": pin},
            {},
            planned,
            {("primary", "a"): row},
            {"a": ({}, dict(completed_at="2026-01-01T00:00:00Z"))},
            ["old"],
            timestamp("2026-01-01T00:03:00Z"),
            progress=True,
        )

    summary = check()
    assert summary["group_count"] == 1
    step = summary["steps"]["primary"]
    assert step["voter"] == "b" and step["joint_groups"]["data"] == group
    restart["ready_during"] = list("bde")
    with pytest.raises(ValueError, match="lost group quorum"):
        check()
    restart["ready_during"] = list("bc")
    with pytest.raises(ValueError, match="lost group quorum"):
        check()
    restart["ready_during"] = list("bcde")
    outgoing["quorum"] = 1
    with pytest.raises(ValueError, match="invalid quorum"):
        check()
    outgoing["quorum"] = 2
    row["recovered_at"] = "2026-01-01T00:04:00Z"
    with pytest.raises(ValueError, match="out-of-order"):
        check()
