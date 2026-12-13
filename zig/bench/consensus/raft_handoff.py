# SPDX-License-Identifier: Apache-2.0
"""Cold handoff of a native Raft raw shard to disjoint QuePaxa voters."""

import argparse
import hashlib
import json
import os
import select
import shutil
import subprocess
import tempfile
from contextlib import ExitStack, contextmanager
from pathlib import Path

from durable_comparison import raft_leader, start, verify
from process_recovery import Replica, SERVICE_KEY, expect


def command(binary, root, i, mode, *paths):
    return [str(binary), str(i), mode, "0", str(root), "162", *map(str, paths)]


def plan_digest(plan):
    # Independent control-plane encoding. The destination receives this pin
    # through its host configuration even when the package is stale.
    h = hashlib.sha256(b"Antfly Raft to QuePaxa cold handoff v1")
    h.update(plan["migration"].to_bytes(16, "little"))
    for field in ("group", "term", "index", "application"):
        h.update(plan[field].to_bytes(8, "little"))
    h.update(bytes(plan["snapshot_sha256"]))
    for field in ("source_voters", "target_voters"):
        h.update(bytes([len(plan[field])]))
        for node in plan[field]:
            h.update(node.to_bytes(8, "little"))
    return h.hexdigest()


def run_command(argv, *, error=None):
    result = subprocess.run(
        argv,
        input=b"http://127.0.0.1:1 http://127.0.0.1:2 http://127.0.0.1:3\n",
        capture_output=True,
        timeout=20,
        env={**os.environ, "ANTFLY_TEST_RECOVERY_KEY": SERVICE_KEY},
    )
    if error is None:
        if result.returncode:
            raise AssertionError(result.stderr.decode())
    elif result.returncode == 0 or error not in result.stderr.decode():
        raise AssertionError(
            f"expected {error}, got {result.returncode}: {result.stderr!r}"
        )
    return result.stdout


def wait_line(proc, expected):
    if not select.select([proc.stdout], [], [], 20)[0]:
        raise TimeoutError(f"did not reach {expected!r}")
    expect(proc.stdout.readline(), expected)


@contextmanager
def prepare(argv):
    with subprocess.Popen(
        argv,
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        env={**os.environ, "ANTFLY_TEST_RECOVERY_KEY": SERVICE_KEY},
    ) as proc:
        try:
            wait_line(proc, b"prepared\n")
            yield proc
        finally:
            if proc.poll() is None:
                proc.kill()


def stop_raft(nodes):
    for node in nodes:
        node.process.stdin.close()
    for node in nodes:
        expect(node.process.wait(timeout=15), 0)
        node.process.stdout.close()
        node.process = None


def exercise(raft, quepaxa, root, previous):
    src, dst = root / "raft", root / "quepaxa"
    src.mkdir()
    dst.mkdir()
    old = [Replica(raft, src, i) for i in range(3)]
    new = [Replica(quepaxa, dst, i) for i in range(3)]
    snapshot = root / "snapshot"
    package = root / "handoff.json"
    rows = {}

    def routes(voters):
        endpoints = " ".join(node.url for node in new)
        for voter in voters:
            new[voter].check(endpoints, "configured")

    def export(writer):
        cut, term = map(int, old[writer].request(f"export {snapshot}").split())
        return {
            "migration": 9081,
            "group": 162,
            "term": term,
            "index": cut,
            "application": int.from_bytes(b"AFRAWS01", "big"),
            "snapshot_sha256": list(hashlib.sha256(snapshot.read_bytes()).digest()),
            "source_voters": [11, 12, 13],
            "target_voters": [21, 22, 23],
        }

    def seal(i, mode="seal"):
        return command(raft, old[i].root, i, mode, package)

    def install(i):
        return command(
            quepaxa, new[i].root, i, "raft-install", package, snapshot, authorized
        )

    try:
        start(old, range(3), "raft")
        old[0].check("campaign", "ok")
        expect(raft_leader(old, range(3)), 0)
        for i in range(12):
            reply = old[0].request(f"write {i + 1} 32 put:k{i}=v{i}")
            if not reply.startswith("ok "):
                raise AssertionError(reply)
            rows[f"k{i}"] = f"v{i}"
        verify(old, range(3), "raft", rows)
        plan = export(0)
        package.write_text(json.dumps({"plan": plan}))
        run_command(seal(0), error="LsmRootWriterAlreadyOpen")
        stop_raft(old)

        # All three owners hold their writer locks without retiring the group.
        # Abort before any seal, recover the original group and commit again.
        with ExitStack() as stack:
            held = [stack.enter_context(prepare(seal(i, "prepare"))) for i in range(3)]
            run_command(
                command(raft, old[0].root, 0, "recover"),
                error="LsmRootWriterAlreadyOpen",
            )
            for proc in held:
                proc.communicate(input=b"abort\n", timeout=10)
                expect(proc.returncode, 0)
        start(old, range(3), "raft")
        writer = raft_leader(old, range(3))
        reply = old[writer].request("write 90 32 put:abort=still-raft")
        if not reply.startswith("ok "):
            raise AssertionError(reply)
        rows["abort"] = "still-raft"
        verify(old, range(3), "raft", rows)
        plan = export(writer)
        authorized = plan_digest(plan)
        cut, term = plan["index"], plan["term"]
        stop_raft(old)
        for key, bad, error in (
            ("index", cut - 1, "SourcePrefixChanged"),
            ("term", term + 1, "SourcePrefixChanged"),
            ("source_voters", [11, 12, 14], "SourceConfigurationChanged"),
            ("snapshot_sha256", [0] * 32, "HandoffSnapshotMismatch"),
        ):
            package.write_text(json.dumps({"plan": {**plan, key: bad}}))
            run_command(seal(0), error=error)
        package.write_text(json.dumps({"plan": plan}))
        with ExitStack() as stack:
            held = [stack.enter_context(prepare(seal(i, "prepare"))) for i in range(3)]
            held[0].stdin.write(b"seal-wait\n")
            held[0].stdin.flush()
            wait_line(held[0], b"cut seal\n")
            held[0].kill()
            held[0].wait(timeout=10)
            receipts = [json.loads(run_command(seal(0)))]
            receipts.append(
                json.loads(held[1].communicate(input=b"seal\n", timeout=10)[0])
            )
            expect(held[1].returncode, 0)
            package.write_text(json.dumps({"plan": plan, "seals": receipts}))
            run_command(install(0), error="IncompleteHandoff")
            receipts.append(
                json.loads(held[2].communicate(input=b"seal\n", timeout=10)[0])
            )
            expect(held[2].returncode, 0)
        package.write_text(
            json.dumps({"plan": {**plan, "migration": 9082}, "seals": receipts})
        )
        run_command(seal(0), error="ConflictingHandoff")
        run_command(install(0), error="ConflictingHandoff")
        package.write_text(json.dumps({"plan": plan, "seals": receipts}))
        run_command(
            command(
                quepaxa,
                new[0].root,
                0,
                "raft-install",
                package,
                snapshot,
                plan_digest({**plan, "migration": 9082}),
            ),
            error="UnauthorizedHandoff",
        )
        forged = [dict(r) for r in receipts]
        forged[0]["authenticator"] = [0] * 32
        package.write_text(json.dumps({"plan": plan, "seals": forged}))
        run_command(install(0), error="InvalidHandoffReceipt")
        package.write_text(json.dumps({"plan": plan, "seals": receipts}))
        original = snapshot.read_bytes()
        snapshot.write_bytes(original + b"x")
        run_command(install(0), error="HandoffSnapshotMismatch")
        snapshot.write_bytes(original)
        for i, point in enumerate(("raft_manifest", "raft_image")):
            new[i].start(
                "raft-install", (package, snapshot, authorized, point), cut=point
            )
            new[i].kill()
        # A projection at the correct index from a different origin cannot
        # satisfy an interrupted install. Use copies of stopped voters only.
        mismatched = root / "mismatched"
        shutil.copytree(new[0].root, mismatched)
        shutil.copytree(old[0].root / "shard", mismatched / "shard", dirs_exist_ok=True)
        run_command(
            command(
                quepaxa, mismatched, 0, "raft-install", package, snapshot, authorized
            ),
            error="MissingHandoffOrigin",
        )
        for node in new:
            node.start("raft-install", (package, snapshot, authorized))
        routes(range(3))
        verify(new, range(3), "quepaxa", rows)
        for i in range(3):
            run_command(
                command(raft, old[i].root, i, "recover"), error="RaftReplicaSealed"
            )
            if previous:
                run_command(
                    command(previous, old[i].root, i, "recover"),
                    error="InvalidReplicaState",
                )
        new[0].check("write 700 32 put:post=quepaxa", f"ok {cut + 1}")
        rows["post"] = "quepaxa"
        for node in new:
            node.kill()
        for i in (1, 2):
            new[i].start("raft-recover", (package, snapshot, authorized))
        routes((1, 2))
        new[1].state("read", cut + 1, rows)
        new[1].check("write 700 32 put:post=quepaxa", f"ok {cut + 1}")
        new[2].check("write 700 32 put:post=conflict", "error RequestConflict")
        new[1].check("write 701 32 put:next=survivors", f"ok {cut + 2}")
        rows["next"] = "survivors"
        new[0].start("raft-recover", (package, snapshot, authorized))
        routes([0])
        verify(new, range(3), "quepaxa", rows)

        # A replayed install can reopen an intact voter beyond the base. A
        # projection alone cannot replace that voter's missing vote history.
        new[0].kill()
        missing_log = root / "missing-log"
        shutil.copytree(new[0].root / "shard", missing_log / "shard")
        run_command(
            command(
                quepaxa, missing_log, 0, "raft-install", package, snapshot, authorized
            ),
            error="MissingReplicaLog",
        )
        new[0].start("raft-install", (package, snapshot, authorized))
        routes([0])
        new[0].state("read", cut + 2, rows)
        print(
            f"Raft cut {term}/{cut}, recovered all {len(rows)} rows at QuePaxa index {cut + 2}"
        )
    finally:
        for node in old + new:
            node.kill(verify=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raft", type=Path)
    parser.add_argument("quepaxa", type=Path)
    parser.add_argument("--previous-raft", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(
        prefix="quepaxa-raft-cut-", dir=".zig-cache"
    ) as root:
        exercise(
            args.raft.resolve(), args.quepaxa.resolve(), Path(root), args.previous_raft
        )


if __name__ == "__main__":
    main()
