# SPDX-License-Identifier: Apache-2.0
"""Drive real WAL-backed replicas over stdio and kill them at durable boundaries."""

import json
import os
from pathlib import Path
import select
import signal
import subprocess
import sys
import tempfile
import time
from urllib.parse import urlsplit


def expect(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, received {actual!r}")


class Replica:
    def __init__(self, binary, root, node):
        self.binary = binary
        self.root = root / str(node)
        self.root.mkdir()
        self.node = node
        self.process = None
        self.url = None
        self.buffer = b""

    def start(self, mode=None, extra=(), cut=None):
        port = urlsplit(self.url).port if self.url else 0
        mode = mode or ("recover" if self.url else "create")
        self.process = subprocess.Popen(
            [self.binary, str(self.node), mode, str(port), str(self.root), *extra],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            bufsize=0,
        )
        self.buffer = b""
        ready = self.receive()
        if cut is not None:
            expect(ready, f"cut {cut}")
            return
        prefix = "ready http://127.0.0.1:"
        if not ready.startswith(prefix):
            raise AssertionError(f"replica {self.node} reported {ready!r}")
        address = ready.removeprefix("ready ")
        if self.url:
            expect(address, self.url)
        self.url = address

    def send(self, command):
        self.process.stdin.write((command + "\n").encode())

    def receive(self):
        fd = self.process.stdout.fileno()
        deadline = time.monotonic() + 30
        while b"\n" not in self.buffer:
            left = deadline - time.monotonic()
            if left <= 0 or not select.select([fd], [], [], left)[0]:
                raise TimeoutError(
                    f"replica {self.node} timed out with {self.buffer!r}"
                )
            chunk = os.read(fd, 8192)
            if not chunk:
                raise RuntimeError(
                    f"replica {self.node} closed stdout with {self.buffer!r}"
                )
            self.buffer += chunk
            if len(self.buffer) > 65536:
                raise ValueError(f"replica {self.node} exceeded response limit")
        line, self.buffer = self.buffer.split(b"\n", 1)
        return line.decode()

    def request(self, command):
        self.send(command)
        return self.receive()

    def check(self, command, response):
        actual = self.request(command)
        if actual != response:
            raise AssertionError(
                f"replica {self.node} {command!r}: expected {response!r}, received {actual!r}"
            )

    def state(self, command, cursor, rows, applications=None):
        result = json.loads(self.request(command))
        expect(result["cursor"], cursor)
        expect(
            sorted((r["key"], r["value"]) for r in result["rows"]), sorted(rows.items())
        )
        if applications is not None:
            expect(result["applications"], applications)

    def kill(self, verify=True):
        proc = self.process
        if proc is None:
            return
        try:
            proc.kill()
            code = proc.wait(timeout=10)
            if verify:
                expect(code, -signal.SIGKILL)
        finally:
            proc.stdin.close()
            proc.stdout.close()
            self.process = None


def exercise(binary, root):
    nodes = [Replica(binary, root, i) for i in range(3)]
    a, b, c = nodes

    def start(*peers):
        for peer in peers:
            peer.start()
        endpoints = " ".join(n.url for n in nodes)
        for peer in peers:
            peer.check(endpoints, "configured")

    try:
        start(*nodes)
        a.check("commit 101 put:x=one", "ok 1")
        for peer in nodes:
            peer.kill()
        start(b, c)
        c.state("read", 1, {"x": "one"})
        b.check("write 101 1 put:x=one", "ok 1")
        b.check("write 101 1 put:x=changed", "error RequestConflict")

        b.check("arm decision", "armed")
        b.check("write 102 8 put:y=two", "cut decision")
        b.kill()
        c.kill()
        start(a, c)
        two = {"x": "one", "y": "two"}
        a.state("read", 2, two)
        c.check("write 102 8 put:y=two", "ok 2")

        a.check("arm applied", "armed")
        a.check("write 103 8 put:x=three", "cut applied")
        a.kill()
        c.kill()
        start(a)
        three = {**two, "x": "three"}
        a.state("inspect", 3, three, applications=0)
        a.check("write 103 0 put:x=three", "ok 3")
        a.state("inspect", 3, three, applications=0)
        a.check("read", "error QuorumUnavailable")

        start(b)
        b.state("read", 3, three)
        b.check("arm vote", "armed")
        a.send("write 104 8 put:z=four")
        expect(b.receive(), "cut vote")
        a.kill()
        b.kill()
        start(b, c)
        four = {**three, "z": "four"}
        c.state("read", 4, four)
        c.check("write 104 0 put:z=four", "ok 4")
        b.state("read", 4, four)
        start(a)
        a.state("read", 4, four)
        a.check("write 104 0 put:z=four", "ok 4")

        a.check("commit 105 put:w=five", "ok 5")
        a.check("commit 106 put:w=six", "ok 6")
        a.check("write 106 1 put:w=six", "error ApplyBudgetExhausted")
        a.state("inspect", 5, {**four, "w": "five"})
        a.check("write 106 1 put:w=six", "ok 6")
        a.check("write 105 0 put:w=five", "ok 5")
        for peer in nodes:
            peer.kill()
        start(*nodes)
        six = {**four, "w": "six"}
        for peer in nodes:
            peer.state("read", 6, six)

        b.kill()
        c.kill()
        a.check("write 107 8 put:l=alone", "error QuorumUnavailable")
        a.state("inspect", 6, six)
        a.kill()
        start(b, c)
        b.check("write 108 8 put:l=winner", "ok 7")
        start(a)
        a.state("read", 7, {**six, "l": "winner"})
        a.check("write 107 8 put:l=alone", "ok 8")
        a.check("write 108 0 put:l=winner", "ok 7")
        eight = {**six, "l": "alone"}
        for peer in nodes:
            peer.state("read", 8, eight)

        # The same client identity reaches two proposers with different bytes.
        # Either value can win, but a single receipt must survive a full restart.
        a.send("write 109 8 put:l=left")
        b.send("write 109 8 put:l=right")
        replies = [a.receive(), b.receive()]
        expect(sorted(replies), ["error RequestConflict", "ok 9"])
        winner = ("left", "right")[replies.index("ok 9")]
        loser = ("left", "right")[replies.index("error RequestConflict")]
        for peer in nodes:
            peer.kill()
        start(*nodes)
        for peer in nodes:
            peer.state("read", 9, {**eight, "l": winner})
            peer.check(f"write 109 0 put:l={winner}", "ok 9")
            peer.check(f"write 109 0 put:l={loser}", "error RequestConflict")
    finally:
        for peer in nodes:
            peer.kill(verify=False)


def exercise_membership(binary, root):
    before, after = root / "before", root / "after"
    before.mkdir()
    after.mkdir()
    old = [Replica(binary, before, i) for i in range(3)]
    new = [Replica(binary, after, i) for i in range(3)]

    def configure(nodes):
        addresses = " ".join(n.url for n in nodes)
        for n in nodes:
            n.check(addresses, "configured")

    def join(node, donor, cut=None):
        peer = old[donor]
        node.start(
            "join",
            (str(11 + donor), peer.url + "/quepaxa/v1/peer", cut or "none"),
            cut=cut,
        )

    try:
        for n in old:
            n.start("ordered-create")
        configure(old)
        a, b, c = old
        a.check("commit 51 put:row=before", "ok 1")
        a.check("arm decision", "armed")
        a.check("seal", "cut decision")
        a.kill()
        for n in (b, c):
            n.check("seal", "ok 2")

        # Receiver lost the old donor partway through its own durable import.
        # Another sealed voter provides the suffix from the same history.
        join(new[0], 1, "inherited")
        new[0].kill()
        b.kill()
        join(new[0], 2)
        join(new[1], 2, "activation")
        new[1].kill()
        join(new[2], 2)
        c.kill()
        # Even the receiver killed before its activation acknowledgment can
        # boot locally with every old process offline.
        new[1].start("successor-recover")
        configure(new)
        new[0].state("read", 2, {"row": "before"})
        new[0].check("write 51 0 put:row=before", "ok 1")
        new[0].check("write 51 0 put:row=other", "error RequestConflict")
        new[0].check("write 52 16 put:row=after", "ok 3")
        for n in new:
            n.kill()
        for n in new:
            n.start("successor-recover")
        configure(new)
        for n in old:
            n.start("ordered-recover")
        configure(old)
        for n in old:
            n.check("read", "error ConfigurationSealed")
            n.check("commit 53 put:row=stale", "error ConfigurationSealed")
        for n in new:
            n.state("read", 3, {"row": "after"})
    finally:
        for n in old + new:
            n.kill(verify=False)


if __name__ == "__main__":
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="quepaxa-process-", dir=cache) as root:
        binary = Path(sys.argv[1]).resolve()
        directory = Path(root).resolve()
        exercise(binary, directory)
        exercise_membership(binary, directory)
    print(
        "Process recovery passed at vote, decision, application, history import and epoch activation boundaries."
    )
