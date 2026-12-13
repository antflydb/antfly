# SPDX-License-Identifier: Apache-2.0
"""Roll a three-voter QuePaxa shard between two builds on its original WALs."""

import argparse
import tempfile
from pathlib import Path

from durable_comparison import start, verify
from process_recovery import Replica


def exercise(previous, candidate, root):
    nodes = [Replica(previous, root, i) for i in range(3)]
    rows = {}
    receipts = []

    def write(voter):
        slot = len(receipts) + 1
        key = f"k{slot}"
        value = f"value{slot}"
        request = f"write {slot} 32 put:{key}={value}"
        receipt = f"ok {slot}"
        nodes[voter].check(request, receipt)
        rows[key] = value
        receipts.append((request, receipt))

    def verify_receipts(voter):
        nodes[voter].state("read", len(receipts), rows)
        for request, receipt in receipts:
            nodes[voter].check(request, receipt)
        nodes[voter].check("write 1 32 put:k1=conflict", "error RequestConflict")

    try:
        start(nodes, range(3), "quepaxa")
        write(0)
        for binary, order in ((candidate, (0, 1, 2)), (previous, (2, 1, 0))):
            for voter in order:
                node = nodes[voter]
                node.kill()
                # The surviving majority must accept a write during the roll.
                write((voter + 1) % 3)
                node.binary = binary
                start(nodes, [voter], "quepaxa")
                verify_receipts(voter)
                write(voter)
                verify(nodes, range(3), "quepaxa", rows)

        for node in nodes:
            node.kill()
        # Exclude the last writer and reopen one voter of each build.
        nodes[2].binary = candidate
        start(nodes, [1, 2], "quepaxa")
        verify_receipts(1)
        verify_receipts(2)
        print(
            f"Recovered {len(receipts)} receipts across upgrade, rollback and cold majority"
        )
    finally:
        for node in nodes:
            node.kill(verify=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("previous", type=Path)
    parser.add_argument("candidate", type=Path)
    args = parser.parse_args()
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="quepaxa-rolling-", dir=cache) as root:
        exercise(args.previous.resolve(), args.candidate.resolve(), Path(root))


if __name__ == "__main__":
    main()
