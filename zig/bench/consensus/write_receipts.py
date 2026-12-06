# SPDX-License-Identifier: Apache-2.0
"""Verify what each receipt promises on two independent WAL-backed shards."""

import sys
import tempfile
from pathlib import Path

from durable_comparison import raft_leader, verify
from process_recovery import Replica, expect


def start(nodes, voters):
    for voter in voters:
        nodes[voter].start()
    endpoints = " ".join(node.url for node in nodes)
    for voter in voters:
        nodes[voter].check(endpoints, "configured")


def receipt(node, command):
    reply = node.request(command)
    if not reply.startswith("ok "):
        raise AssertionError(f"{command} returned {reply!r}")
    return int(reply[3:])


def run(binary, protocol, root):
    nodes = [Replica(binary, root, voter) for voter in range(3)]
    try:
        # Keep the QuePaxa projection caller-driven to observe the interval
        # between a durable decision and local state-machine application.
        start(nodes, range(3))
        if protocol == "raft":
            nodes[0].check("campaign", "ok")
            expect(raft_leader(nodes, range(3)), 0)

        writer = nodes[0]
        writer.check(
            "result 10 128 put:unsupported=no", "error ApplicationResultsUnavailable"
        )
        committed = receipt(writer, "commit 11 put:first=one")
        if protocol == "quepaxa":
            writer.state("inspect", 0, {})
            writer.check("write 11 0 put:first=one", "error ApplyBudgetExhausted")
            writer.state("inspect", 0, {})
            expect(receipt(writer, "write 11 1 put:first=one"), committed)
        applied = receipt(writer, "write 12 128 put:second=two")
        if applied <= committed:
            raise AssertionError("applied receipt did not follow the previous write")
        expected = {"first": "one", "second": "two"}
        if protocol == "raft":
            verify(nodes, range(3), protocol, expected)
        else:
            for node in nodes:
                node.state("read", applied, expected)

        for node in nodes[1:]:
            node.kill()
        if protocol == "raft":
            isolated = receipt(writer, "propose 13 put:unconfirmed=lost")
            if isolated <= applied:
                raise AssertionError("isolated Raft leader reused a prior index")
            denied = writer.request("commit 15 put:isolated=no")
            if denied not in ("error NotLeader", "error Timeout"):
                raise AssertionError(f"isolated Raft commit returned {denied!r}")
        else:
            writer.check("propose 13 put:unconfirmed=lost", "error QuorumUnavailable")
            writer.check("commit 15 put:isolated=no", "error QuorumUnavailable")
        # No voter in this next majority received the isolated command.
        writer.kill()
        start(nodes, (1, 2))
        survivor = raft_leader(nodes, (1, 2)) if protocol == "raft" else 1
        replacement = receipt(nodes[survivor], "write 14 128 put:replacement=three")
        expected["replacement"] = "three"
        if protocol == "quepaxa":
            for voter in (1, 2):
                nodes[voter].state("read", replacement, expected)
        else:
            verify(nodes, (1, 2), protocol, expected)
        start(nodes, [0])
        if protocol == "quepaxa":
            writer.state("read", replacement, expected)
        else:
            verify(nodes, [0], protocol, expected)
        print(
            f"{protocol} recovered both acknowledged writes and the replacement on all three voters"
        )
    finally:
        for node in nodes:
            node.kill(verify=False)


def main():
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    raft, quepaxa = sys.argv[1:]
    for protocol, binary in (("raft", raft), ("quepaxa", quepaxa)):
        with tempfile.TemporaryDirectory(prefix="write-receipts-", dir=cache) as root:
            run(Path(binary).resolve(), protocol, Path(root))


if __name__ == "__main__":
    main()
