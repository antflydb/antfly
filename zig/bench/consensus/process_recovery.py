# SPDX-License-Identifier: Apache-2.0
"""Drive real WAL-backed replicas over stdio and kill them at durable boundaries."""

import argparse
import json
import os
import select
import shutil
import signal
import subprocess
import tempfile
import time
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

SERVICE_KEY = os.urandom(32).hex()


def expect(actual, expected):
    if actual != expected:
        raise AssertionError(f"expected {expected!r}, received {actual!r}")


class Replica:
    def __init__(
        self,
        binary,
        root,
        node,
        group=162,
        *,
        peer_timeout_ms=2000,
        max_response_bytes=65536,
        local_batch_limit=None,
        native_first=False,
    ):
        self.binary = binary
        self.root = root / str(node)
        self.root.mkdir()
        self.group = group
        self.peer_timeout_ms = peer_timeout_ms
        self.max_response_bytes = max_response_bytes
        self.local_batch_limit = local_batch_limit
        self.native_first = native_first
        self.node = node
        self.process = None
        self.url = None
        self.buffer = bytearray()

    def start(self, mode=None, extra=(), cut=None):
        port = urlsplit(self.url).port if self.url else 0
        mode = mode or ("recover" if self.url else "create")
        self.process = subprocess.Popen(
            [
                self.binary,
                str(self.node),
                mode,
                str(port),
                str(self.root),
                str(self.group),
                *extra,
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            bufsize=0,
            env={
                **os.environ,
                "ANTFLY_TEST_RECOVERY_KEY": SERVICE_KEY,
                "ANTFLY_TEST_PEER_TIMEOUT_MS": str(self.peer_timeout_ms),
                "ANTFLY_TEST_QUEPAXA_NATIVE_FIRST": "1" if self.native_first else "0",
                **(
                    {"ANTFLY_TEST_QUEPAXA_LOCAL_BATCH": str(self.local_batch_limit)}
                    if self.local_batch_limit is not None
                    else {}
                ),
            },
        )
        self.buffer = bytearray()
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
        newline = self.buffer.find(b"\n")
        while newline < 0:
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
            start = len(self.buffer)
            self.buffer.extend(chunk)
            newline = self.buffer.find(b"\n", start)
            line_bytes = len(self.buffer) if newline < 0 else newline
            if line_bytes > self.max_response_bytes:
                raise ValueError(f"replica {self.node} exceeded response limit")
        line = self.buffer[:newline]
        del self.buffer[: newline + 1]
        return line.decode()

    def request(self, command, *, retry_writer=False):
        deadline = time.monotonic() + 5
        while True:
            self.send(command)
            actual = self.receive()
            if (
                not retry_writer
                or actual != "error RaftApplyWriterUnavailable"
                or time.monotonic() >= deadline
            ):
                return actual
            # The ordered writer may yield to a storage worker. Retry the
            # identical request (including its ID) after that admission turn.
            time.sleep(0.01)

    def check(self, command, response):
        retry_writer = (
            command == "read" or command.startswith("write ")
        ) and response != "error RaftApplyWriterUnavailable"
        actual = self.request(command, retry_writer=retry_writer)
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


def exercise_five_voters(binary, root):
    nodes = [Replica(binary, root, index) for index in range(5)]
    a, b, c, d, e = nodes

    def start(*peers):
        for peer in peers:
            peer.start()
        endpoints = " ".join(peer.url for peer in nodes)
        for peer in peers:
            peer.check(endpoints, "configured")

    first = "a" * 4096
    second = "b" * 4096
    before_cut = {"first": first, "second": second, "new": "three"}
    after_cut = {**before_cut, "uncertain": "four"}
    try:
        start(*nodes)
        d.kill()
        e.kill()
        a.check(f"write 101 8 put:first={first}", "ok 1")
        b.check(f"write 102 8 put:second={second}", "ok 2")
        for peer in (a, b, c):
            peer.kill()

        # The next majority overlaps the acknowledgement quorum only at c.
        start(c, d)
        d.check("read", "error QuorumUnavailable")
        d.check("write 103 8 put:new=three", "error QuorumUnavailable")
        start(e)
        e.check("write 103 8 put:new=three", "ok 3")
        e.check(f"write 101 0 put:first={first}", "ok 1")
        e.check("write 101 0 put:first=other", "error RequestConflict")
        for peer in (c, d, e):
            peer.state("read", 3, before_cut)

        # Lose the proposer after its decision reaches disk and before it
        # announces the result. The next cold majority overlaps only at d.
        c.check("arm decision", "armed")
        c.check("write 104 8 put:uncertain=four", "cut decision")
        for peer in (c, d, e):
            peer.kill()
        start(a, b, d)
        b.state("read", 4, after_cut)
        b.check("write 104 0 put:uncertain=four", "ok 4")
        b.check("write 104 0 put:uncertain=other", "error RequestConflict")

        start(c, e)
        for peer in nodes:
            peer.state("read", 4, after_cut)
        for peer in nodes:
            peer.kill()
        start(*nodes)
        for peer in nodes:
            peer.state("inspect", 4, after_cut, applications=0)
            peer.check("write 104 0 put:uncertain=four", "ok 4")

        # Visit every three-of-five quorum. Only one voter from the previous
        # write survives each cold restart. Read before writing so a new write
        # cannot conceal a lost or stale value.
        majorities = (
            (a, b, c),
            (a, d, e),
            (b, c, d),
            (a, c, e),
            (b, d, e),
            (a, c, d),
            (a, b, e),
            (c, d, e),
            (a, b, d),
            (b, c, e),
        )
        expect(len(set(map(frozenset, majorities))), 10)
        rows = dict(after_cut)
        previous = nodes
        receipts = []
        for index, majority in enumerate(majorities, start=5):
            for peer in previous:
                peer.kill()
            start(*majority)
            writer = next((p for p in majority if p not in previous), majority[0])
            writer.state("read", index - 1, rows)
            if receipts:
                expect(len(set(previous).intersection(majority)), 1)
                last_id, last_index = receipts[-1]
                writer.check(
                    f"write {last_id} 0 put:counter={last_index}", f"ok {last_index}"
                )
                writer.check(
                    f"write {last_id} 0 put:counter=changed", "error RequestConflict"
                )
            request_id = index + 100
            writer.check(f"write {request_id} 32 put:counter={index}", f"ok {index}")
            receipts.append((request_id, index))
            rows["counter"] = str(index)
            previous = majority
        for peer in previous:
            peer.kill()
        start(*nodes)
        for peer in nodes:
            peer.state("read", 4 + len(majorities), rows)
            for request_id, index in receipts:
                peer.check(f"write {request_id} 0 put:counter={index}", f"ok {index}")
    finally:
        for peer in nodes:
            peer.kill(verify=False)

    print("Five-voter recovery passed across all ten cold majorities.")


def exercise_stalled_voter(binary, root):
    directory = root / "stalled"
    directory.mkdir()
    # A controller reply is due in 30 seconds. Each outstanding peer RPC
    # could wait 120 seconds, so progress must precede that timeout.
    nodes = [Replica(binary, directory, i, peer_timeout_ms=120_000) for i in range(3)]
    a, b, c = nodes
    try:
        for node in nodes:
            node.start()
        endpoints = " ".join(n.url for n in nodes)
        for node in nodes:
            node.check(endpoints, "configured")
        c.kill()
        a.check("write 10 8 put:x=one", "ok 1")
        b.state("read", 1, {"x": "one"})
        a.check("write 11 8 put:x=two", "ok 2")
        os.kill(a.process.pid, signal.SIGSTOP)
        _, status = os.waitpid(a.process.pid, os.WUNTRACED)
        expect(os.WIFSTOPPED(status), True)

        c.start()
        c.check(endpoints, "configured")
        c.state("inspect", 0, {})
        # C has neither entry. B learned the first and recorded the second.
        # A stays suspended while the surviving pair repairs and takes writes.
        c.state("read", 2, {"x": "two"})
        c.check("write 11 0 put:x=two", "ok 2")
        b.check("write 12 8 put:y=three", "ok 3")
        final = {"x": "two", "y": "three"}
        c.state("read", 3, final)
        os.kill(a.process.pid, signal.SIGCONT)
        a.state("read", 3, final)
    finally:
        for node in nodes:
            node.kill(verify=False)


def exercise_followers(binary, root):
    directory = root / "followers"
    directory.mkdir()
    nodes = [Replica(binary, directory, i, peer_timeout_ms=120_000) for i in range(3)]
    a, b, c = nodes

    def projected(node, cursor, expected):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            state = json.loads(node.request("inspect"))
            if state["cursor"] == cursor:
                expect({r["key"]: r["value"] for r in state["rows"]}, expected)
                return
            time.sleep(0.01)
        raise TimeoutError(
            f"voter {node.node} did not apply slot {cursor} in the background"
        )

    try:
        for node in nodes:
            node.start("follow-create")
        addresses = " ".join(n.url for n in nodes)
        for node in nodes:
            node.check(addresses, "configured")
        a.check("write 41 8 put:x=one", "ok 1")
        projected(b, 1, {"x": "one"})
        projected(c, 1, {"x": "one"})
        os.kill(a.process.pid, signal.SIGSTOP)
        _, status = os.waitpid(a.process.pid, os.WUNTRACED)
        expect(os.WIFSTOPPED(status), True)
        b.check("write 42 8 put:y=two", "ok 2")
        projected(c, 2, {"x": "one", "y": "two"})

        # Closing the control stream drains a worker even while one remote
        # call is waiting on a stopped process with a 120-second timeout.
        c.process.stdin.close()
        expect(c.process.wait(timeout=10), 0)
        c.process.stdout.close()
        c.process = None
        b.kill()
        c.start("follow-recover")
        c.check(addresses, "configured")
        projected(c, 2, {"x": "one", "y": "two"})
        os.kill(a.process.pid, signal.SIGCONT)
        projected(a, 2, {"x": "one", "y": "two"})
        c.check("seal", "ok 3")
        b.start("follow-recover")
        b.check(addresses, "configured")
        for node in nodes:
            projected(node, 3, {"x": "one", "y": "two"})
            node.check("write 43 8 put:z=stale", "error ConfigurationSealed")
    finally:
        for node in nodes:
            node.kill(verify=False)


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


def exercise_documents(binary, directory):
    root = directory / "documents"
    root.mkdir()
    nodes = [Replica(binary, root, i) for i in range(3)]
    successor = root / "successor"
    successor.mkdir()
    new = [Replica(binary, successor, i) for i in range(3)]
    a, b, c = nodes

    def start(*peers):
        for peer in peers:
            peer.start("document-recover" if peer.url else "document-create")
        endpoints = " ".join(n.url for n in nodes)
        for peer in peers:
            peer.check(endpoints, "configured")

    def batch(**mutation):
        return json.dumps(
            {"table": "docs", "batch": {**mutation, "sync_level": "write"}},
            separators=(",", ":"),
        )

    def state(peer, command, cursor, raw, count, applications=None):
        line = peer.request(command, retry_writer=command == "read")
        observed = json.loads(line)
        expect(observed["cursor"], cursor)
        expect(observed["raw"], raw)
        expect(json.loads(observed["document"])["count"], count)
        if applications is not None:
            expect(observed["applications"], applications)

    insert = batch(inserts={"counter": {"count": 0}})
    increment = batch(
        transforms=[
            {
                "key": "counter",
                "operations": [{"op": "$inc", "path": "count", "value": 1}],
            }
        ]
    )
    try:
        start(*nodes)
        a.check(f"write 1 8 {insert}", "ok 1")
        state(a, "read", 1, 1, 0)

        # The projection is durable, but the document mutation has not run.
        a.check("arm projection", "armed")
        a.check(f"write 2 8 {increment}", "cut projection")
        for peer in nodes:
            peer.kill()
        start(a)
        state(a, "inspect", 1, 2, 0)
        a.check("read", "error QuorumUnavailable")
        start(b)
        a.check(f"write 2 8 {increment}", "ok 2")
        state(a, "read", 2, 2, 1)

        # The exact-position native receipt and transform have both landed.
        # Replaying slot three must not increment the counter a second time.
        a.check("arm document", "armed")
        a.check(f"write 3 8 {increment}", "cut document")
        a.kill()
        b.kill()
        start(a)
        state(a, "inspect", 2, 3, 2)
        start(c)
        a.check(f"write 3 8 {increment}", "ok 3")
        state(a, "read", 3, 3, 2)
        state(c, "read", 3, 3, 2)
        a.check(f"write 3 8 {insert}", "error RequestConflict")
        # The completion receipt is durable but the client loses its reply.
        a.check("arm applied", "armed")
        a.check(f"write 4 8 {increment}", "cut applied")
        a.kill()
        start(b)
        state(b, "read", 4, 4, 3)
        c.check(f"write 4 8 {increment}", "ok 4")
        b.kill()
        c.kill()
        start(*nodes)
        state(a, "read", 4, 4, 3, applications=0)
        for peer in (b, c):
            state(peer, "read", 4, 4, 3)

        def txn(number, phase, **fields):
            return {"phase": phase, "txn_id": f"{number:032x}", **fields}

        for number in (1, 2):
            begin = txn(
                number,
                "begin",
                begin_timestamp=str(100 + number),
                created_at_ns=str(100 + number),
                topology_epoch="1",
                participants=["table2:00000004:docs:162"],
            )
            a.check(
                f"write {100 + number} 8 {batch(_transaction=begin)}",
                f"ok {4 + number}",
            )
        prepare_a, prepare_b = [
            batch(
                _transaction=txn(n, "prepare", topology_epoch="1"),
                inserts={"counter": {"count": 10 + n}},
            )
            for n in (1, 2)
        ]
        a.check(f"write 107 8 {prepare_a}", "ok 7")
        state(b, "read", 7, 7, 3)
        # Lose the proposer's in-memory rejection before it publishes a result.
        a.check("arm document", "armed")
        a.check(f"write 108 8 {prepare_b}", "cut document")
        a.kill()
        b.check("arm retry_document", "armed")
        b.check(f"write 108 8 {prepare_b}", "error RaftApplyWriterUnavailable")
        b.check(f"write 108 8 {prepare_b}", "error IntentConflict")
        state(b, "read", 8, 8, 3)
        # Release the conflicting intent and submit identical bytes with a new
        # request ID. Only the new request is allowed to acquire the intent.
        resolve_a = batch(
            _transaction=txn(1, "resolve", status="committed", commit_version="201")
        )
        b.check(f"write 109 8 {resolve_a}", "ok 9")
        b.check(f"write 108 0 {prepare_b}", "error IntentConflict")
        state(b, "read", 9, 9, 11)
        b.check(f"write 110 8 {prepare_b}", "ok 10")
        resolve_b = batch(
            _transaction=txn(2, "resolve", status="committed", commit_version="202")
        )
        b.check(f"write 111 8 {resolve_b}", "ok 11")
        start(a)
        for peer in nodes:
            state(peer, "read", 11, 11, 12)
            peer.check(f"write 108 0 {prepare_b}", "error IntentConflict")
            peer.check(f"write 110 0 {prepare_b}", "ok 10")

        for peer in nodes:
            peer.check("seal", "ok 12")
        a.kill()
        # Copy the complete, stopped application to one new voter. Its
        # successor WAL is supplied independently by a sealed donor.
        shutil.copytree(
            a.root,
            new[0].root,
            dirs_exist_ok=True,
            ignore=lambda path, _: {"wal"} if Path(path) == a.root else set(),
        )
        donor = ("12", b.url + "/quepaxa/v1/peer", "none")
        for index, peer in enumerate(new):
            peer.start(
                "document-join-retained" if index == 0 else "document-join", donor
            )
        for peer in (b, c):
            peer.check(f"write 5 8 {increment}", "error ConfigurationSealed")
            peer.kill()
        endpoints = " ".join(peer.url for peer in new)
        for peer in new:
            peer.check(endpoints, "configured")
        state(new[0], "inspect", 11, 11, 12, applications=0)
        for index, peer in enumerate(new):
            state(peer, "read", 12, 12, 12, applications=1 if index == 0 else 12)
            peer.check(f"write 4 0 {increment}", "ok 4")
            peer.check(f"write 108 0 {prepare_b}", "error IntentConflict")
        new[0].check(f"write 5 8 {increment}", "ok 13")
        for peer in new:
            peer.kill()
        for peer in new:
            peer.start("document-successor-recover")
        for peer in new:
            peer.check(endpoints, "configured")
        for peer in new:
            state(peer, "read", 13, 13, 13)
            peer.check(f"write 108 0 {prepare_b}", "error IntentConflict")
    finally:
        for peer in nodes + new:
            peer.kill(verify=False)


def reject_start(peer, mode, error, *extra, voter=None, binary=None, native_first=None):
    if native_first is None:
        native_first = peer.native_first
    result = subprocess.run(
        [
            binary or peer.binary,
            str(peer.node if voter is None else voter),
            mode,
            "0",
            str(peer.root),
            str(peer.group),
            *extra,
        ],
        capture_output=True,
        stdin=subprocess.DEVNULL,
        # Previous debug replicas symbolize the entire error trace on exit.
        timeout=60 if binary is not None and binary != peer.binary else 20,
        env={
            **os.environ,
            "ANTFLY_TEST_RECOVERY_KEY": SERVICE_KEY,
            "ANTFLY_TEST_EXPECT_START_ERROR": error,
            "ANTFLY_TEST_QUEPAXA_NATIVE_FIRST": "1" if native_first else "0",
        },
    )
    if result.returncode == 0 or error.encode() not in result.stderr:
        raise AssertionError(f"{mode} expected {error}: {result.stderr!r}")


def exercise_host_placement(binary, directory):
    root = directory / "host-placement"
    root.mkdir()
    expected_id = "1" * 32
    foreign_id = "2" * 32

    def command(path, role, incarnation=expected_id, metadata=41, group=901, cut=None):
        args = [binary, "placement", path, role, str(metadata), str(group), incarnation]
        return args + ([cut] if cut else [])

    def check(path, role, result, **kwargs):
        done = subprocess.run(
            command(path, role, **kwargs),
            input=b"go\n",
            capture_output=True,
            timeout=20,
            check=True,
        )
        expect(done.stdout.splitlines(), [b"ready", result.encode()])

    def line(proc):
        if not select.select([proc.stdout], [], [], 20)[0]:
            raise AssertionError("placement process timed out")
        return proc.stdout.readline().decode().strip()

    def start(*args, **kwargs):
        return subprocess.Popen(
            command(*args, **kwargs),
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            bufsize=0,
        )

    for cut in ("prepared", "published"):
        path = root / cut
        path.mkdir()
        proc = start(path, "provision", cut=cut)
        try:
            expect(line(proc), "ready")
            proc.stdin.write(b"go\n")
            expect(line(proc), f"cut {cut}")
        finally:
            proc.kill()
            proc.communicate(timeout=10)
        expect(proc.returncode, -signal.SIGKILL)
        if cut == "prepared":
            check(path, "recover", "error MissingAgentPlacement")
            (candidate,) = path.glob(".antfly-agent-setup-*")
            unrelated = candidate / "retained-data"
            unrelated.write_bytes(b"keep")
            check(path, "provision", "error AgentPlacementStorageOccupied")
            expect((path / "replicas").exists(), False)
            expect(unrelated.read_bytes(), b"keep")
            unrelated.unlink()
            check(path, "provision", "ok")
            # A retry completes the interrupted candidate in place.
            expect(list(path.glob(".antfly-agent-setup-*")), [])
        check(path, "recover", "ok")
        check(path, "provision", "ok")
        check(path, "raft", "error AgentPlacementMismatch")
        for role in ("recover", "provision"):
            for changed in (
                dict(incarnation=foreign_id),
                dict(metadata=42),
                dict(group=902),
            ):
                check(path, role, "error AgentPlacementMismatch", **changed)
        (seal,) = (path / "replicas" / "antfly-agent-placement").iterdir()
        seal.write_bytes(b"damaged")
        check(path, "recover", "error InvalidAgentPlacement")
        seal.unlink()
        check(path, "raft", "error AgentPlacementMismatch")
        check(path, "recover", "error InvalidAgentPlacement")
        check(path, "provision", "error InvalidAgentPlacement")

    for existing in ("legacy", "empty", "catalog", "snapshots"):
        path = root / existing
        path.mkdir()
        if existing in ("legacy", "empty"):
            (path / "replicas").mkdir()
            if existing == "legacy":
                (path / "replicas" / "retained-history").write_bytes(b"raft")
            check(path, "raft", "ok")
            check(path, "provision", "error MissingAgentPlacement")
        else:
            if existing == "catalog":
                (path / "catalog").write_bytes(b"retained-catalog")
            else:
                (path / "snapshots").mkdir()
                (path / "snapshots" / "checkpoint").write_bytes(b"raft-cut")
            check(path, "provision", "error AgentPlacementStorageOccupied")
            expect((path / "replicas").exists(), False)

    # Hold a contender immediately before the no-replace rename. Another
    # host starts serving first; resuming the stale installer must preserve
    # the published root and its data, even when both shared a staging path.
    for winner in ("raft", "same", "foreign"):
        path = root / f"delayed-{winner}"
        path.mkdir()
        paused = start(path, "provision", cut="prepared")
        try:
            expect(line(paused), "ready")
            paused.stdin.write(b"go\n")
            expect(line(paused), "cut prepared")
            role = "raft" if winner == "raft" else "provision"
            ident = foreign_id if winner == "foreign" else expected_id
            check(path, role, "ok", incarnation=ident)
            row = path / "replicas" / "serving-data"
            row.write_bytes(b"live")
            paused.stdin.write(b"resume\n")
            expected = {
                "raft": "error MissingAgentPlacement",
                "same": "ok",
                "foreign": "error AgentPlacementMismatch",
            }
            expect(line(paused), expected[winner])
            expect(paused.wait(timeout=10), 0)
            expect(row.read_bytes(), b"live")
            check(
                path, "raft" if winner == "raft" else "recover", "ok", incarnation=ident
            )
        finally:
            paused.kill()
            paused.communicate(timeout=10)

    # Release live contenders only after each has opened its input pipe.
    for trial, roles in enumerate(
        (("provision", "provision"), ("provision", "foreign"), ("raft", "provision"))
    ):
        path = root / f"race-{trial}"
        path.mkdir()
        children = []
        try:
            for role in roles:
                args = (
                    ("provision", foreign_id)
                    if role == "foreign"
                    else (role, expected_id)
                )
                children.append(start(path, *args))
            for child in children:
                expect(line(child), "ready")
            for child in children:
                child.stdin.write(b"go\n")
            results = [line(child) for child in children]
            for child in children:
                expect(child.wait(timeout=10), 0)
            expect(results.count("ok"), 2 if roles[0] == roles[1] else 1)
            winner = roles[results.index("ok")]
            check(
                path,
                "raft",
                "ok" if winner == "raft" else "error AgentPlacementMismatch",
            )
            for ident in (expected_id, foreign_id):
                wanted = (
                    "error MissingAgentPlacement"
                    if winner == "raft"
                    else (
                        "ok"
                        if (ident == foreign_id) == (winner == "foreign")
                        else "error AgentPlacementMismatch"
                    )
                )
                check(path, "recover", wanted, incarnation=ident)
        finally:
            for child in children:
                child.kill()
                child.communicate(timeout=10)


def exercise_metadata_source_binding(binary, directory):
    source = "41 " + "1" * 32
    competing = "41 " + "2" * 32
    mismatch = "error AgentPlacementMismatch"
    for crash in (False, True):
        root = directory / ("source-crash" if crash else "source-race")
        root.mkdir()
        nodes = [Replica(binary, root, i, group=901) for i in range(3)]
        a, b, c = nodes

        def start(*peers):
            for peer in peers:
                fresh = peer.url is None
                cut = ("decision",) if fresh and crash and peer is a else ()
                peer.start(
                    "bound-metadata-create" if fresh else "bound-metadata-recover",
                    extra=cut,
                )
            for peer in peers:
                peer.check(" ".join(node.url for node in nodes), "configured")

        try:
            start(*nodes)
            a.check(f"verify {source}", "error MissingAgentSource")
            a.check("claim 0", "error MissingMetadataIncarnation")
            a.check("incarnation " + "1" * 32, "error AgentSourceBindingRequired")
            a.send(f"bind {source}")
            if crash:
                # A majority voted for A, but the decision has not been
                # announced and the submitting process cannot acknowledge it.
                expect(a.receive(), "cut decision")
                a.kill()
                b.check(f"bind {competing}", mismatch)
                winner, loser = source, competing
                start(a)
            else:
                b.send(f"bind {competing}")
                outcomes = [a.receive(), b.receive()]
                expect(sorted(outcomes), sorted(["ok", mismatch]))
                winner, loser = (
                    (source, competing) if outcomes[0] == "ok" else (competing, source)
                )
            # Install the first projection on a voter that has learned the
            # decision in its WAL but has never applied the binding command.
            b.check(f"verify {winner}", "ok")
            b.check("export-source-snapshot", "ok")
            c.check("learn-source 1", "ok")
            c.check("export-source-snapshot", "error MissingMetadataSnapshot")
            earlier = directory / "first-source.snapshot"
            if crash:
                shutil.copyfile(earlier, c.root / "source.snapshot")
                c.check("install-source-snapshot", "error WrongApplicationHistory")
            else:
                shutil.copyfile(b.root / "source.snapshot", earlier)
            shutil.copyfile(b.root / "source.snapshot", c.root / "source.snapshot")
            c.check("install-source-snapshot", "ok")
            a.kill()
            b.kill()
            c.check(f"verify {loser}", mismatch)
            c.check(f"verify {winner}", "ok")
            c.check("claim 0", "error QuorumUnavailable")
            start(a, b)
            for peer in nodes:
                peer.check(f"verify {winner}", "ok")
                peer.check(f"bind {loser}", mismatch)
                peer.check(f"bind {winner}", "ok")
                peer.check("verify 42 " + winner.split()[1], mismatch)
            a.check("claim 0", "owner 11 2")
            for peer in nodes:
                peer.kill()
            reject_start(a, "metadata-recover", "ReplicaManifestMismatch")
            start(*nodes)
            for peer in nodes:
                peer.check(f"verify {loser}", mismatch)
                peer.check(f"verify {winner}", "ok")
            a.check("claim 0", "owner 11 2")
            # Give the second history the losing source from the first race.
            source, competing = loser, winner
        finally:
            for peer in nodes:
                peer.kill(verify=False)


def exercise_metadata_voters(binary, directory):
    root = directory / "metadata-voters"
    root.mkdir()
    nodes = [Replica(binary, root, i, group=41) for i in range(3)]
    a, b, c = nodes
    alternate = directory / "metadata-other-incarnation"
    alternate.mkdir()
    other_nodes = [Replica(binary, alternate, i, group=a.group) for i in range(3)]
    other = other_nodes[0]
    other_id = "2" * 32

    def start(*peers):
        for peer in peers:
            peer.start("metadata-recover" if peer.url else "metadata-create")
        for peer in peers:
            peer.check(" ".join(n.url for n in nodes), "configured")

    def claim(peer, previous):
        word, node, generation = peer.request(f"claim {previous}").split()
        expect((word, int(node)), ("owner", 11 + peer.node))
        generation = int(generation)
        if generation <= previous:
            raise AssertionError("handoff reused a generation")
        return generation

    try:
        for cut in (
            "genesis_claim",
            "genesis_manifest",
            "genesis_checkpoint",
            "genesis_ready",
        ):
            a.start(
                "metadata-create" if cut == "genesis_claim" else "metadata-recover",
                extra=(cut,),
                cut=cut,
            )
            reject_start(a, "metadata-create", "ReplicaAlreadyOpen")
            a.kill()
            reject_start(a, "table-recover", "ReplicaManifestMismatch")
            reject_start(
                a, "metadata-recover", "ReplicaManifestMismatch", "new-incarnation"
            )

        # An active voter at index zero already owns its application. Neither
        # retrying provision nor recovering may enroll an empty replacement.
        projection = a.root / "metadata"
        saved = root / "saved-projection"
        projection.rename(saved)
        for mode in ("metadata-recover", "metadata-create"):
            reject_start(a, mode, "MissingMetadataCheckpoint")
        projection.rename(root / "rejected-empty-projection")
        saved.rename(projection)

        # Cross two pristine WALs while the projected incarnation is still
        # absent. The manifest itself must distinguish these histories.
        other.start("metadata-create", extra=("new-incarnation",))
        other.kill()
        original_wal = root / "saved-wal"
        (a.root / "wal").rename(original_wal)
        (other.root / "wal").rename(a.root / "wal")
        reject_start(a, "metadata-recover", "ReplicaManifestMismatch")
        (a.root / "wal").rename(other.root / "wal")
        original_wal.rename(a.root / "wal")

        start(*nodes)
        # Same group, voter IDs and cluster secret. Misrouting to two live
        # members of the other history must not supply a voting majority.
        other.start("metadata-recover", extra=("new-incarnation",))
        other.check(" ".join((other.url, b.url, c.url)), "configured")
        other.check(f"incarnation {other_id}", "error QuorumUnavailable")
        a.check("claim 0", "error MissingMetadataIncarnation")
        a.check(f"incarnation {other_id}", "error ConflictingIncarnation")
        a.check("incarnation 0123456789abcdef0123456789abcdef", "ok")
        c.check("poll alice", "null")
        generation = claim(a, 0)
        old_token = a.request("token")
        expect(json.loads(old_token)["generation"], generation)
        value = a.request("queued-record alice")
        expect(json.loads(value)["owner"], "alice")

        # Establish a fully independent history with the very same numeric
        # owner and generation. Only the original token's incarnation differs.
        other.kill()
        for peer in other_nodes:
            mode = "metadata-recover" if peer.url else "metadata-create"
            peer.start(mode, extra=("new-incarnation",))
        for peer in other_nodes:
            peer.check(" ".join(n.url for n in other_nodes), "configured")
        other.check(f"incarnation {other_id}", "ok")
        expect(claim(other, 0), generation)
        other_token = other.request("token")
        first_fields, other_fields = json.loads(old_token), json.loads(other_token)
        if first_fields.pop("incarnation") == other_fields.pop("incarnation"):
            raise AssertionError("independent histories issued the same incarnation")
        expect(first_fields, other_fields)
        other.check(f"publish {old_token} {value}", "error NotLeader")
        other.check(f"publish {other_token} {value}", "ok")
        a.check("read", "null")
        for peer in other_nodes:
            peer.kill()
        a.kill()
        moved = claim(b, generation)
        start(a)
        a.check(f"publish {old_token} {value}", "error NotLeader")
        returned = claim(a, moved)
        a.check(f"publish {old_token} {value}", "error NotLeader")
        a.check("read", "null")
        token = a.request("token")
        expect(json.loads(token)["generation"], returned)
        # The polling replica misses publication, then restarts with the
        # owner offline. It must repair its row using the remaining majority.
        c.kill()
        a.check(f"publish {token} {value}", "ok")
        a.kill()
        start(c)
        c.check("poll alice", "queued")
        c.check("read", value)
        c.check("poll mallory", "null")
        c.check("poll alice 2", "null")
        c.check("token", "error NotLeader")
        b.kill()
        c.check("poll alice", "error ReadUnavailable")
        c.check("poll mallory", "error ReadUnavailable")
        start(a, b)
        final_generation = claim(b, returned)
        b.check("read", value)
        for peer in nodes:
            peer.kill()

        # The foreign projection contains the same job row at a position
        # also present in B's WAL, but its checkpoint belongs to another prefix.
        local = b.root / "metadata"
        foreign = other.root / "metadata"
        saved = root / "saved-owner-projection"
        local.rename(saved)
        foreign.rename(local)
        reject_start(b, "metadata-recover", "WrongApplicationHistory")
        local.rename(foreign)
        saved.rename(local)
        start(*nodes)
        b.check("read", value)
        a.check(f"publish {token} {value}", "error NotLeader")

        # The public API admits an attempt on the assigned member with no
        # Raft leader or restore worker. An untouched running row still has
        # the old claim when the paused owner tries to publish.
        b.check("driver", "owner")
        c.check("driver", "follower")
        paused = b.request("begin")
        expect(json.loads(paused)["lease_term"], final_generation)
        next_generation = claim(c, final_generation)
        b.check("driver", "follower")
        c.check("driver", "owner")
        b.check(f"finish {paused}", "error NotLeader")
        a.check("poll alice", "running")
        current = c.request("begin")
        expect(json.loads(current)["lease_term"], next_generation)
        c.check(f"finish {current}", "succeeded")
        a.check("poll alice", "succeeded")
        a.check("poll alice 2", "null")
    finally:
        for peer in nodes + other_nodes:
            peer.kill(verify=False)


def exercise_routed_table(binary, directory):
    root = directory / "routed-table"
    root.mkdir()
    nodes = [Replica(binary, root, i) for i in range(3)]
    a, b, c = nodes
    increment = 'batch docs {"transforms":[{"key":"counter","operations":[{"op":"$inc","path":"count","value":1}]}],"sync_level":"write"}'

    def start(*peers):
        for peer in peers:
            peer.start("table-recover" if peer.url else "table-create")
        for peer in peers:
            peer.check(" ".join(node.url for node in nodes), "configured")

    def state(peer, index, count):
        row = json.loads(peer.request("read", retry_writer=True))
        expect((row["cursor"], row["raw"]), (index, index))
        expect(json.loads(row["document"])["count"], count)
        if not row["version"]:
            raise AssertionError(f"missing document revision at slot {index}")
        return row["version"]

    try:
        # Only a provision request may reserve an empty directory. An
        # existing data root cannot be adopted, even before the first vote.
        b.root.rmdir()
        reject_start(b, "table-recover", "MissingReplicaLog")
        expect(b.root.exists(), False)
        reject_start(a, "table-recover", "MissingReplicaLog")
        foreign = a.root / "foreign-data"
        foreign.write_bytes(b"belongs to another deployment")
        reject_start(a, "table-create", "ReplicaDirectoryOccupied")
        expect(foreign.read_bytes(), b"belongs to another deployment")
        foreign.unlink()

        # Interrupt the same voter at each boundary, then resume the claim
        # with ordinary recovery before a peer route has opened.
        for point in (
            "genesis_claim",
            "genesis_manifest",
            "genesis_checkpoint",
            "genesis_ready",
        ):
            a.start(
                "table-create" if point == "genesis_claim" else "table-recover",
                extra=(point,),
                cut=point,
            )
            reject_start(a, "table-create", "ReplicaAlreadyOpen")
            a.kill()
            if point == "genesis_claim":
                reject_start(a, "table-create", "ReplicaManifestMismatch", voter=b.node)
            reject_start(
                a, "table-recover", "ReplicaManifestMismatch", "new-incarnation"
            )

        # A completed installation always needs its durable application,
        # including when its prefix is empty and the provision call repeats.
        receipt = a.root / "quepaxa-applied.v1"
        saved = receipt.with_suffix(".saved")
        receipt.rename(saved)
        reject_start(a, "table-create", "FileNotFound")
        expect(receipt.exists(), False)
        saved.rename(receipt)
        wal = a.root / "wal"
        saved_wal = root / "saved-wal"
        wal.rename(saved_wal)
        reject_start(a, "table-create", "MissingReplicaLog")
        if wal.exists():
            wal.rename(root / "rejected-empty-wal")
        saved_wal.rename(wal)

        # Previous builds already have a manifest and checkpoint but no
        # enrollment markers. They can recover in place, never be adopted as new.
        markers = [
            next(a.root.glob("quepaxa-genesis-v1-*")),
            a.root / "quepaxa-serving.v1",
        ]
        for marker in markers:
            marker.rename(root / marker.name)
        reject_start(a, "table-create", "ReplicaDirectoryOccupied")
        a.start("table-recover")
        a.kill()
        for marker in markers:
            (root / marker.name).rename(marker)
        start(*nodes)
        a.check(
            'batch docs {"inserts":{"counter":{"count":0}},"sync_level":"write"}', "ok"
        )
        # Independent clients may submit identical increments. Each invocation
        # must get its own identity, including two concurrent proposers.
        for _ in range(3):
            a.send(increment)
            b.send(increment)
            expect(a.receive(), "ok")
            expect(b.receive(), "ok")
        revisions = [state(peer, 8, 6) for peer in nodes]
        expect(len(set(revisions)), 1)
        a.check("capture-route docs counter", "captured")
        a.check(
            'batch-captured docs {"inserts":{"zulu":{"count":99}}}',
            "error TopologyChanged",
        )
        b.check("capture-route docs counter", "captured")
        b.send(increment.replace("batch ", "batch-race ", 1))
        expect(b.receive(), "cut routed payload")
        # b has validated the old fence and retained its command. A different
        # row wins the same slot on a+c. The losing proposer must authorize
        # the next slot against the replacement catalog before it can publish.
        a.check(increment, "ok")
        b.send("replace-catalog")
        expect(b.receive(), "error TopologyChanged")
        b.check(
            increment.replace("batch ", "batch-captured ", 1), "error TopologyChanged"
        )
        b.check(increment, "error TopologyChanged")
        b.check("lookup read_index counter", "error TopologyChanged")
        # Ledger has a valid catalog route to group 163. This host only mounts
        # group 162, so no ledger proposal should reach consensus.
        a.check(
            increment.replace("docs", "ledger"),
            "error PreDispatchDecisionAdmissionUnavailable",
        )
        a.check(
            increment.replace("batch docs", "batch-captured ledger"),
            "error TopologyChanged",
        )
        # This fixture cannot prepare direct enrichments for the routed write.
        a.check(
            'batch docs {"inserts":{"counter":{"count":99}},"commit_requires":"direct_enrichments"}',
            "error CommitRequirementUnavailable",
        )
        b.kill()
        a.kill()
        # Admission retries a missing quorum until the routing budget expires.
        # After quorum returns, verify that the increment never reached the log.
        c.check(increment, "error CatalogRoutingSnapshotTimeout")
        start(b)
        state(c, 9, 7)
        c.check(increment.replace('"write"', '"full_index"'), "ok")
        c.kill()
        b.kill()
        # Losing the serving marker must never turn an already participating
        # WAL back into a fresh voter, even when the caller repeats provision.
        ready = b.root / "quepaxa-serving.v1"
        ready.rename(root / ready.name)
        reject_start(b, "table-create", "ReplicaAlreadyParticipated")
        (root / ready.name).rename(ready)
        b.start("table-create")
        b.kill()
        reject_start(b, "table-recover", "ReplicaManifestMismatch", "new-incarnation")
        start(a, b)
        expect(state(a, 10, 8), state(b, 10, 8))
        a.check("arm applied", "armed")
        a.check(increment, "cut applied")
        a.kill()
        start(c)
        expect(state(b, 11, 9), state(c, 11, 9))
        b.check("arm lose_decision_reply", "armed")
        b.check(increment, "error RaftBatchWriteOutcomeUnknown")
        b.kill()
        start(a)
        expect(state(c, 12, 10), state(a, 12, 10))

        # Only a matching durable result can upgrade an interrupted apply.
        # The first confirmation must survive losing its proposer. The second
        # receipt is inaccessible to the caller, so it must report uncertainty
        # even though both cold survivors will observe the effect.
        a.check("arm lose_apply_reply", "armed")
        a.send(increment)
        expect(a.receive(), "cut applied reply")
        expect(a.receive(), "probe matched receipt")
        expect(a.receive(), "ok")
        confirmed = state(a, 13, 11)
        a.kill()
        c.kill()
        start(b, c)
        expect(state(b, 13, 11), confirmed)
        expect(state(c, 13, 11), confirmed)

        c.check("arm hide_apply_receipt", "armed")
        c.send(increment)
        expect(c.receive(), "cut applied reply")
        expect(c.receive(), "probe matched receipt")
        expect(c.receive(), "error RaftBatchWriteOutcomeUnknown")
        c.kill()
        b.kill()
        start(a, b)
        expect(state(a, 14, 12), state(b, 14, 12))
        a.check('batch docs {"deletes":["counter"],"sync_level":"propose"}', "ok")
        row = json.loads(b.request("read", retry_writer=True))
        expect((row["cursor"], row["document"]), (15, None))
    finally:
        for peer in nodes:
            peer.kill(verify=False)


def exercise_table_reads(binary, directory):
    root = directory / "routed-table-reads"
    root.mkdir()
    nodes = [Replica(binary, root, i, peer_timeout_ms=10000) for i in range(3)]
    a, b, c = nodes
    try:
        for peer in nodes:
            peer.start("table-create")
        for peer in nodes:
            peer.check(" ".join(node.url for node in nodes), "configured")
        put = 'batch docs {"inserts":{"counter":{"count":1}},"sync_level":"write"}'
        a.check(put, "ok")
        c.check("lookup stale counter", "null")
        a.kill()
        expect(json.loads(c.request("lookup read_index counter")), {"count": 1})
        c.check("lookup read_index absent", "null")
        rows = json.loads(c.request("scan-range read_index a l"))
        expect(
            [json.loads(row) for row in rows.splitlines()],
            [{"_id": "counter", "count": 1}],
        )

        # A queued request on a live but stopped socket cannot return a
        # cached value or inherit the ten-second peer timeout.
        c.check("capture-route docs counter", "captured")
        os.kill(b.process.pid, signal.SIGSTOP)
        started = time.monotonic()
        c.check("lookup read_index counter 150", "error Timeout")
        if time.monotonic() - started > 3:
            raise AssertionError("read deadline waited for the stalled peer timeout")
        expect(json.loads(c.request("lookup stale counter")), {"count": 1})
        started = time.monotonic()
        blocked = put.replace("batch docs", "batch-timed 150 docs").replace(
            "counter", "blocked"
        )
        refused = c.request(blocked)
        assert refused in (
            "error CatalogRoutingSnapshotTimeout",
            "error PreDispatchDecisionAdmissionUnavailable",
        ), refused
        if time.monotonic() - started > 3:
            raise AssertionError(
                "pre-dispatch write deadline waited for the stalled peer timeout"
            )
        os.kill(b.process.pid, signal.SIGCONT)

        c.check("lookup read_index blocked", "null")
        b.check(put.replace('":1}', '":2}'), "ok")
        c.check("arm cancel_read_at_document", "armed")
        c.check("lookup read_index counter", "error Canceled")
        expect(json.loads(c.request("lookup read_index counter")), {"count": 2})
        expect(json.loads(c.request("inspect"))["cursor"], 3)
        # Pause the remaining remote voter after the local replica retains
        # the payload. Recovery may complete this command after the deadline.
        c.check(
            'batch docs {"inserts":{"deadline":{"count":0},"canceled":{"count":0}},"sync_level":"write"}',
            "ok",
        )
        for key, resume, deadline_ms in (
            ("deadline", "continue", 1000),
            ("canceled", "cancel", 8000),
        ):
            batch = {
                "transforms": [
                    {
                        "key": key,
                        "operations": [{"op": "$inc", "path": "count", "value": 1}],
                    }
                ],
                "sync_level": "write",
            }
            c.send(f"batch-timed-race {deadline_ms} docs {json.dumps(batch)}")
            expect(c.receive(), "cut routed payload")
            os.kill(b.process.pid, signal.SIGSTOP)
            started = time.monotonic()
            c.send(resume)
            expect(c.receive(), "error RaftBatchWriteOutcomeUnknown")
            if time.monotonic() - started > 3:
                raise AssertionError(
                    f"dispatched write waited for the peer timeout on {resume}"
                )
            os.kill(b.process.pid, signal.SIGCONT)
            recovered = json.loads(c.request(f"lookup read_index {key}"))
            if recovered not in ({"count": 0}, {"count": 1}):
                raise AssertionError(
                    f"unexpected value after uncertain write: {recovered!r}"
                )
        b.kill()
        c.check("lookup read_index counter", "error ReadUnavailable")
        c.check("lookup read_index absent", "error ReadUnavailable")
        c.check("lookup leader_lease counter", "error ReadUnavailable")
        c.check("scan-range read_index a l", "error ReadUnavailable")
    finally:
        for peer in nodes:
            peer.kill(verify=False)


def exercise_cross_shard(binary, directory):
    # Two physical tables, each with an independent WAL and three HTTP voters.
    groups = {}
    for table, group in (("docs", 162), ("ledger", 163)):
        root = directory / f"transaction-{group}"
        root.mkdir()
        groups[table] = [Replica(binary, root, i, group) for i in range(3)]
    members = ["table2:00000004:docs:162", "table2:00000006:ledger:163"]
    a, b, c = groups["docs"]
    x, y, z = groups["ledger"]

    def start(table, *peers):
        for peer in peers:
            peer.start("document-recover" if peer.url else "document-create")
        endpoints = " ".join(node.url for node in groups[table])
        for peer in peers:
            peer.check(endpoints, "configured")

    def command(table, request, number, phase, mutation=None, **fields):
        batch = {
            "_transaction": {"txn_id": f"{number:032x}", "phase": phase, **fields},
            "sync_level": "write",
            **(mutation or {}),
        }
        envelope = json.dumps({"table": table, "batch": batch}, separators=(",", ":"))
        return f"write {request} 16 {envelope}"

    def record(peer, number):
        return json.loads(peer.request(f"txn {number:032x}", retry_writer=True))

    def row(peer):
        snapshot = json.loads(peer.request("read", retry_writer=True))
        expect(snapshot["cursor"], snapshot["raw"])
        return (
            json.loads(snapshot["document"])["count"] if snapshot["document"] else None
        )

    def worker_page(
        owner,
        target=None,
        *,
        after=None,
        now=250,
        killed_at_apply=False,
        before_ack=None,
        lose_ack=False,
        colocated=False,
    ):
        request = f"recover 1 {now} 1 {after or '-'}"
        if target:
            request += " " + target.url
            if colocated:
                request += " colocated"
        if killed_at_apply:
            owner.send(request)
            ready, _, _ = select.select(
                [owner.process.stdout, target.process.stdout], [], [], 30
            )
            if owner.process.stdout in ready:
                raise AssertionError(
                    f"worker returned before the participant cut: {owner.receive()}"
                )
            if target.process.stdout not in ready:
                raise TimeoutError(
                    "participant did not reach the native apply boundary"
                )
            expect(target.receive(), "cut document")
            target.kill()
            line = owner.receive()
        else:
            line = owner.request(request, retry_writer=True)
        if line == "participant applied":
            if target is None:
                raise AssertionError("unexpected remote delivery")
            if before_ack:
                before_ack()
            line = owner.request("continue")
            if lose_ack:
                expect(line, "cut document")
                owner.kill()
                return None
        progress = json.loads(line)
        expect(progress["record_failures"], 0)
        return progress

    try:
        for table, nodes in groups.items():
            start(table, *nodes)
        b.check(f"txn {1:032x}", "error TxnNotFound")
        route = f"{x.url}/internal/v1/groups/163/tables/ledger/txn-resolve"
        try:
            with urlopen(Request(route, data=b"{}", method="POST"), timeout=3):
                raise AssertionError("unsigned recovery request was accepted")
        except HTTPError as error:
            expect(error.code, 403)
        b.check("recover 0 250 1", "error NotLeader")
        b.check("recover 1 250 0", "error InvalidRecoveryPage")
        for number, decision in ((1, "committed"), (2, "aborted")):
            docs_base, ledger_base = (number - 1) * 5, (number - 1) * 3
            for table, peer, base, count in (
                ("docs", a, docs_base, 10 * number),
                ("ledger", x, ledger_base, 100 * number),
            ):
                begin = command(
                    table,
                    10 * number,
                    number,
                    "begin",
                    participants=members,
                    begin_timestamp=str(100 + number),
                    created_at_ns=str(100 + number),
                    topology_epoch="1",
                )
                peer.check(begin, f"ok {base + 1}")
                prepare = command(
                    table,
                    10 * number + 1,
                    number,
                    "prepare",
                    mutation={"inserts": {"counter": {"count": count}}},
                    topology_epoch="1",
                )
                peer.check(prepare, f"ok {base + 2}")
            after = None
            if number > 1:
                first_page = worker_page(b)
                expect(first_page["scanned"], 1)
                after = first_page["after"]
                expect(after, f"{number - 1:032x}")
            pending = worker_page(b, after=after)
            expect(pending["scanned"], 1)
            expect(pending["successes"], 0)
            expect(record(y, number)["coordinator"], False)
            expect(row(y), None if number == 1 else 100)
            terminal = command(
                "docs",
                10 * number + 2,
                number,
                "resolve",
                status=decision,
                commit_version="201" if decision == "committed" else "0",
            )
            a.check("arm document", "armed")
            a.check(terminal, "cut document")
            a.kill()
            c.kill()
            b.check(f"txn {number:032x}", "error QuorumUnavailable")
            b.check("recover 1 250 1", "error QuorumUnavailable")
            start("docs", c)
            decision_record = record(b, number)
            expect(decision_record["status"], decision)
            expect(decision_record["unresolved"], [members[1]])
            version = decision_record["commit_version"]
            if decision == "committed":
                expect(version, 201)
            expect(record(y, number)["status"], "pending")
            y.kill()
            z.kill()
            failed = worker_page(b, x, after=after)
            expect(failed["failures"], 1)
            expect(record(b, number)["unresolved"], [members[1]])
            start("ledger", y, z)
            x.check("arm document", "armed")
            # Lose the receiver's reply after native application, then stop
            # both groups before another worker can confirm delivery.
            ambiguous = worker_page(b, x, after=after, killed_at_apply=True)
            expect(ambiguous["failures"], 1)
            for peer in (b, c, y, z):
                peer.kill()
            start("docs", a, c)
            start("ledger", y, z)

            def advance_coordinator(number=number, docs_base=docs_base):
                marker = json.dumps(
                    {
                        "table": "docs",
                        "batch": {
                            "inserts": {"marker": {"n": number}},
                            "sync_level": "write",
                        },
                    },
                    separators=(",", ":"),
                )
                a.check(f"write {10 * number + 8} 16 {marker}", f"ok {docs_base + 4}")

            # An unrelated chosen slot invalidates the worker's local ACK.
            stale = worker_page(c, y, after=after, before_ack=advance_coordinator)
            expect(stale["failures"], 1)
            expect(record(c, number)["unresolved"], [members[1]])
            expect(record(y, number)["status"], decision)
            if number == 1:
                # The coordinator durably applies its ACK, then dies before
                # publishing the result. The next owner must see the retired debt.
                c.check("arm document", "armed")
                worker_page(c, z, after=after, lose_ack=True)
                a.check("recover 1 250 1", "error QuorumUnavailable")
                start("docs", b)
                expect(worker_page(b, after=after)["successes"], 0)
                start("docs", c)
            else:
                completed = worker_page(c, z, after=after)
                expect(completed["failures"], 0)
                expect(completed["successes"], 1)
                start("docs", b)
            expect(worker_page(c, after=after)["successes"], 0)
            expect(
                json.loads(c.request("read", retry_writer=True))["cursor"],
                docs_base + 5,
            )
            start("ledger", x)
            for peer in (a, b, c):
                durable = record(peer, number)
                expect(durable["coordinator"], True)
                expect(durable["status"], decision)
                expect(durable["commit_version"], version)
                expect(durable["unresolved"], [])
                expect(row(peer), 10)
            for peer in (x, y, z):
                expect(
                    json.loads(peer.request("read", retry_writer=True))["cursor"],
                    ledger_base + 3,
                )
                participant = record(peer, number)
                expect(participant["status"], decision)
                expect(participant["commit_version"], version)
                expect(row(peer), 100)

        # The native worker may presume abort only at the coordinator. A
        # participant with the same expired local prepare must retain its vote.
        number = 3
        after = f"{number - 1:032x}"
        expired = 5 * 60 * 1_000_000_000 + 1024
        for table, peer, base in (("docs", a, 10), ("ledger", x, 6)):
            begin = command(
                table,
                30,
                number,
                "begin",
                participants=members,
                begin_timestamp="103",
                created_at_ns="103",
                topology_epoch="1",
            )
            prepare = command(
                table,
                31,
                number,
                "prepare",
                topology_epoch="1",
                mutation={"inserts": {"counter": {"count": 999}}},
            )
            peer.check(begin, f"ok {base + 1}")
            peer.check(prepare, f"ok {base + 2}")
        expect(worker_page(x, after=after, now=expired)["successes"], 0)
        expect(record(x, number)["status"], "pending")
        expect(worker_page(b, after=after, now=expired)["successes"], 1)
        expect(record(b, number)["status"], "aborted")
        expect(record(b, number)["unresolved"], [members[1]])

        expect(
            worker_page(c, z, after=after, now=expired, colocated=True)["successes"], 1
        )
        expect(record(y, number)["status"], "aborted")
        expect(record(c, number)["unresolved"], [])
        collected = worker_page(b, after=after, now=2 * expired)
        expect(collected["scanned"], 1)
        for peer in (a, b, c):
            peer.check(f"txn {number:032x}", "error TxnNotFound")
            expect(row(peer), 10)
        participant_gc = worker_page(y, after=after, now=2 * expired)
        expect(participant_gc["scanned"], 1)
        for peer in (x, y, z):
            peer.check(f"txn {number:032x}", "error TxnNotFound")
            expect(row(peer), 100)

        # Inject incompatible terminal records through the low-level harness.
        # A quorum can order the recovery RPC even though the state machine
        # rejects it. That receipt must never discharge the coordinator's debt.
        number = 4
        after = f"{number - 1:032x}"
        for table, peer, decision in (
            ("docs", a, "committed"),
            ("ledger", x, "aborted"),
        ):
            base = json.loads(peer.request("read", retry_writer=True))["cursor"]
            begin = command(
                table,
                40,
                number,
                "begin",
                participants=members,
                begin_timestamp="104",
                created_at_ns="104",
                topology_epoch="1",
            )
            peer.check(begin, f"ok {base + 1}")
            prepare = command(
                table,
                41,
                number,
                "prepare",
                topology_epoch="1",
                mutation={"inserts": {"counter": {"count": 444}}},
            )
            peer.check(prepare, f"ok {base + 2}")
            resolve = command(
                table,
                42,
                number,
                "resolve",
                status=decision,
                commit_version="204" if decision == "committed" else "0",
            )
            peer.check(resolve, f"ok {base + 3}")
            if table == "ledger":
                remote_terminal_index = base + 3
        rejected = worker_page(a, x, after=after)
        expect((rejected["successes"], rejected["failures"]), (0, 1))
        for nodes in groups.values():
            for peer in nodes:
                peer.kill()
        start("docs", b, c)
        start("ledger", y, z)
        remote_cut = json.loads(y.request("read", retry_writer=True))["cursor"]
        expect(remote_cut, remote_terminal_index + 1)
        rejected = worker_page(c, z, after=after)
        expect((rejected["successes"], rejected["failures"]), (0, 1))
        expect(record(b, number)["unresolved"], [members[1]])
        expect(record(y, number)["status"], "aborted")
        expect(json.loads(z.request("read", retry_writer=True))["cursor"], remote_cut)
        expect(row(z), 100)
    finally:
        for nodes in groups.values():
            for peer in nodes:
                peer.kill(verify=False)


def exercise_mixed_votes(binary, previous, directory):
    root = directory / "mixed-votes"
    root.mkdir()
    nodes = [Replica(previous if i == 1 else binary, root, i) for i in range(3)]
    a, b, c = nodes
    update = 'batch docs {"transforms":[{"key":"document","operations":[{"op":"$inc","path":"count","value":1}]}],"sync_level":"write"}'

    def start(*available):
        for node in available:
            node.start("table-recover" if node.url else "table-create")
        routes = " ".join(node.url for node in nodes)
        for node in available:
            node.check(routes, "configured")

    def state(node, count):
        expect(json.loads(node.request("lookup read_index document")), {"count": count})

    try:
        start(a, b, c)
        c.kill()
        # The new proposer needs the previous decoder for every quorum.
        a.check(
            'batch docs {"inserts":{"document":{"count":0}},"sync_level":"write"}', "ok"
        )
        for _ in range(10):
            a.check(update, "ok")
        a.kill()
        b.kill()
        start(b, c)
        state(b, 10)
        state(c, 10)
        # The previous proposer sends legacy votes to the new decoder.
        b.check(update, "ok")
        state(c, 11)

        # Force the candidate follower to commit grouped WAL records, then
        # reopen that follower and recover the acknowledged writes with the
        # previous decoder on both surviving nodes.
        start(a)
        b.kill()
        state(a, 11)
        before = int(c.request("wal-triples"))
        for _ in range(4):
            a.check(update, "ok")
        if int(c.request("wal-triples")) <= before:
            raise AssertionError(
                "the candidate follower did not commit grouped WAL records"
            )
        a.kill()
        c.kill()
        c.binary = previous
        start(b, c)
        state(b, 15)
        state(c, 15)
    finally:
        for node in nodes:
            node.kill(verify=False)


def exercise_native_first_cuts(binary, previous, directory):
    def command(request, **mutation):
        return f"write {request} 16 " + json.dumps(
            {"table": "docs", "batch": {"sync_level": "write", **mutation}}
        )

    def cold_start(nodes, voters):
        for node in voters:
            node.start("table-recover" if node.url else "table-create")
        endpoints = " ".join(node.url for node in nodes)
        for node in voters:
            node.check(endpoints, "configured")

    for cut in ("document", "projection", "applied"):
        root = directory / f"native-first-{cut}"
        root.mkdir()
        nodes = [Replica(binary, root, i, native_first=True) for i in range(3)]
        leader, follower, witness = nodes
        try:
            cold_start(nodes, nodes)
            leader.check(
                'batch docs {"sync_level":"write","inserts":{"counter":{"count":0}}}',
                "ok",
            )
            accepted = command(
                401,
                inserts={"d-survives": {"count": 1}},
                transforms=[
                    {
                        "key": "counter",
                        "operations": [{"op": "$inc", "path": "count", "value": 1}],
                    }
                ],
            )
            before = json.loads(leader.request("inspect"))["cursor"]
            leader.check(f"arm {cut}", "armed")
            leader.check(accepted, f"cut {cut}")
            for node in nodes:
                node.kill()
            cold_start(nodes, (leader, follower))
            restored = json.loads(leader.request("inspect"))
            expect(restored["raw"], before + (cut != "document"))
            expect(json.loads(restored["document"]), {"count": 1})
            leader.check(accepted, f"ok {before + 1}")
            expect(
                json.loads(leader.request("lookup read_index counter")), {"count": 1}
            )
            expect(json.loads(leader.request("raw-row d-survives")), {"count": 1})

            transaction = {"txn_id": f"{700:032x}", "topology_epoch": "1"}
            for setup in (
                command(
                    402,
                    _transaction={
                        **transaction,
                        "phase": "begin",
                        "begin_timestamp": "100",
                        "created_at_ns": "100",
                        "participants": ["table2:00000004:docs:162"],
                    },
                ),
                command(
                    403,
                    _transaction={**transaction, "phase": "prepare"},
                    inserts={"d-protected": {"count": -1}},
                ),
            ):
                reply = leader.request(setup, retry_writer=True)
                if not reply.startswith("ok "):
                    raise AssertionError(f"intent setup failed: {reply}")
            protected = leader.request("raw-row d-protected")
            before = json.loads(leader.request("inspect"))["cursor"]
            rejected = command(
                404, inserts={"d-second": {"count": 2}}, deletes=["d-protected"]
            )
            leader.check(f"arm {cut}", "armed")
            leader.check(rejected, f"cut {cut}")
            leader.kill()
            follower.kill()
            if cut == "projection":
                for legacy in (binary, previous):
                    if legacy is None:
                        continue
                    reject_start(
                        leader,
                        "table-recover",
                        "ReplicaManifestMismatch",
                        binary=legacy,
                        native_first=False,
                    )
            cold_start(nodes, (leader, follower, witness))
            restored = json.loads(leader.request("inspect"))
            expect(restored["raw"], before + (cut != "document"))
            leader.check(rejected, "error IntentConflict")
            expect(leader.request("raw-row d-protected"), protected)
            leader.check("raw-row d-second", "null")
            leader.check("lookup read_index d-second", "null")
            leader.kill()
            for peer in (follower, witness):
                peer.kill()
            cold_start(nodes, (follower, witness))
            follower.check(rejected, "error IntentConflict")
            expect(follower.request("raw-row d-protected"), protected)
            follower.check("raw-row d-second", "null")
            print(
                f"Native-first recovered accepted and rejected commands across the {cut} cut."
            )
        finally:
            for node in nodes:
                node.kill(verify=False)


def exercise_local_write_batches(binary, previous, directory, *, native_first=False):
    root = directory / (
        "native-first-batches" if native_first else "local-write-batches"
    )
    root.mkdir()
    clients = 16
    limit = 16 if native_first else int(os.environ["ANTFLY_TEST_QUEPAXA_LOCAL_BATCH"])
    nodes = [
        Replica(
            binary,
            root,
            i,
            native_first=native_first,
            local_batch_limit=limit,
        )
        for i in range(3)
    ]
    leader = nodes[0]

    def start(voters, mode):
        for voter in voters:
            nodes[voter].start(mode)
        routes = " ".join(node.url for node in nodes)
        for voter in voters:
            nodes[voter].check(routes, "configured")

    def stream(payloads):
        leader.send(f"batch-stream docs {clients} {len(payloads)}")
        for payload in payloads:
            leader.send(json.dumps({"sync_level": "write", **payload}))
        samples = json.loads(leader.receive())["samples"]
        expect(len(samples), len(payloads))
        return [item["failure"] for item in samples]

    def intent_rejections_since(journal, offset):
        with journal.open("rb") as file:
            file.seek(offset)
            frames = list(iter(lambda: file.read(256), b""))
        return [
            frame
            for frame in frames
            if len(frame) == 256 and frame[93 : 93 + frame[92]] == b"intent_conflict"
        ]

    try:
        start((0, 1, 2), "table-create")
        leader.check('batch docs {"inserts":{"a-tally":{"count":0}}}', "ok")
        count = 64
        increment = {
            "transforms": [
                {
                    "key": "a-tally",
                    "operations": [{"op": "$inc", "path": "count", "value": 1}],
                }
            ]
        }
        before = int(leader.request("wal-pairs"))
        expect(stream([increment] * count), [None] * count)
        # Ordered increments may share a slot. Verify that the queue grouped
        # work within its limit and that every acknowledged operation applied.
        hot_slots = int(leader.request("wal-pairs")) - before
        width = min(clients, limit)
        minimum = (count + width - 1) // width
        if not minimum <= hot_slots < count:
            raise AssertionError(
                f"{count} increments used {hot_slots} slots with width {width}"
            )
        expect(
            json.loads(leader.request("lookup read_index a-tally")), {"count": count}
        )

        inserts = {f"b-{index:04d}": {"count": index} for index in range(count)}
        before = int(leader.request("wal-pairs"))
        expect(
            stream([{"inserts": {key: value}} for key, value in inserts.items()]),
            [None] * count,
        )
        slots = int(leader.request("wal-pairs")) - before
        if not minimum <= slots < count:
            raise AssertionError(f"{count} independent writes consumed {slots} slots")
        # Hold native intents on several distinct keys to force a genuine
        # apply-time rejection without failing ingress validation.
        txn_id = f"{501:032x}"
        held_indexes = (24, 31, 47, 54)
        held = {f"b-{index:04d}": {"count": -1} for index in held_indexes}
        held_puts = {f"c-{index:04d}": {"count": -1} for index in held_indexes}

        def txn(request, phase, fields, mutation=None):
            membership = {"txn_id": txn_id, "phase": phase, **fields}
            body = {
                "_transaction": membership,
                "sync_level": "write",
                **(mutation or {}),
            }
            return f"write {request} 16 " + json.dumps({"table": "docs", "batch": body})

        begin = txn(
            501,
            "begin",
            {
                "begin_timestamp": "100",
                "created_at_ns": "100",
                "topology_epoch": "1",
                "participants": ["table2:00000004:docs:162"],
            },
        )
        prepare = txn(
            502, "prepare", {"topology_epoch": "1"}, {"inserts": {**held, **held_puts}}
        )
        for control in (begin, prepare):
            reply = leader.request(control, retry_writer=True)
            if not reply.startswith("ok "):
                raise AssertionError(f"intent setup failed: {reply}")

        journal = leader.root / "quepaxa-results.v1"
        before = journal.stat().st_size
        updates = stream(
            [
                {"transforms": [{**increment["transforms"][0], "key": key}]}
                for key in inserts
            ],
        )
        expect(updates, ["IntentConflict" if key in held else None for key in inserts])
        proven = sum(
            frame[223] == 1 for frame in intent_rejections_since(journal, before)
        )
        if proven <= len(held):
            raise AssertionError(
                "no grouped intent rejection reached the durable journal"
            )

        before = journal.stat().st_size
        puts = {f"c-{index:04d}": {"count": index} for index in range(count)}
        held_raw = (
            {key: leader.request(f"raw-row {key}") for key in (*held_puts, *held)}
            if native_first
            else {}
        )
        put_outcomes = stream([{"inserts": {key: row}} for key, row in puts.items()])
        if native_first:
            expect(
                put_outcomes,
                ["IntentConflict" if key in held_puts else None for key in puts],
            )
            if sum(
                frame[223] == 1 for frame in intent_rejections_since(journal, before)
            ) <= len(held_puts):
                raise AssertionError("no put cohort published a replay certificate")
            before = journal.stat().st_size
            expect(
                stream([{"deletes": [key]} for key in inserts]),
                ["IntentConflict" if key in held else None for key in inserts],
            )
            if sum(
                frame[223] == 1 for frame in intent_rejections_since(journal, before)
            ) <= len(held):
                raise AssertionError("no delete cohort published a replay certificate")
        else:
            # The projection-first profile can already have mirrored a put.
            if "RaftBatchWriteOutcomeUnknown" not in put_outcomes:
                raise AssertionError(
                    "no put cohort preserved the shared unknown outcome"
                )
            if any(
                frame[223] != 0 for frame in intent_rejections_since(journal, before)
            ):
                raise AssertionError("put rejection published a replay certificate")
            for key, outcome in zip(puts, put_outcomes):
                if key in held_puts:
                    if outcome not in (
                        "IntentConflict",
                        "RaftBatchWriteOutcomeUnknown",
                    ):
                        raise AssertionError(f"conflicting put returned {outcome!r}")
                elif outcome not in (None, "RaftBatchWriteOutcomeUnknown"):
                    raise AssertionError(f"uncontended put returned {outcome!r}")

        abort = txn(503, "resolve", {"status": "aborted", "commit_version": "0"})
        reply = leader.request(abort, retry_writer=True)
        if not reply.startswith("ok "):
            raise AssertionError(f"intent release failed: {reply}")

        # Batch widths depend on admission order. The quiescent prefix can
        # exceed the process reader's 128-entry window. A local inspection
        # witnesses forward progress only. Require a successful quorum read
        # covering the acknowledged leader cursor before using any values.
        target = json.loads(leader.request("inspect"))["cursor"]

        def read_follower(phase):
            follower = nodes[1]
            cursor = json.loads(follower.request("inspect"))["cursor"]
            while True:
                reply = follower.request("read", retry_writer=True)
                if reply == "error ReadApplyBudgetExhausted":
                    progress = json.loads(follower.request("inspect"))["cursor"]
                    if cursor < progress <= target:
                        cursor = progress
                        continue
                if reply.startswith("error "):
                    raise AssertionError(
                        f"follower read {phase} at {cursor}/{target} failed: {reply}"
                    )
                state = json.loads(reply)
                if state["cursor"] < target:
                    raise AssertionError(f"follower read {phase} missed cut {target}")
                return state

        # Reopen one current result journal with the older reader. The
        # other surviving voter can recover the commands from the WAL.
        before_restart = read_follower("before restart")
        follower_journal = nodes[1].root / journal.name
        if not any(
            frame[223] == 1 for frame in intent_rejections_since(follower_journal, 0)
        ):
            raise AssertionError("the cold reader would miss the new journal format")
        for node in nodes:
            node.kill()
        if previous:
            for node in nodes[1:]:
                node.binary = previous
        start((1, 2), "table-recover")
        recovered = read_follower("after restart")
        if recovered["cursor"] < before_restart["cursor"]:
            raise AssertionError("the cold follower lost applied commands")
        expected = {
            key: {"count": row["count"] + (key not in held)}
            for key, row in inserts.items()
            if not native_first or key in held
        }
        expected["a-tally"] = {"count": count}
        expected.update(
            {
                key: row
                for (key, row), outcome in zip(puts.items(), put_outcomes)
                if outcome is None
            }
        )
        for key, row in expected.items():
            expect(json.loads(nodes[1].request(f"lookup read_index {key}")), row)
        for key in held_puts:
            expect(json.loads(nodes[1].request(f"lookup read_index {key}")), None)
        if native_first:
            for key, row in held_raw.items():
                expect(nodes[1].request(f"raw-row {key}"), row)
            for key in inserts.keys() - held.keys():
                nodes[1].check(f"lookup read_index {key}", "null")
                nodes[1].check(f"raw-row {key}", "null")
            for key in puts.keys() - held_puts.keys():
                expect(json.loads(nodes[1].request(f"raw-row {key}")), puts[key])
            print(
                "Native-first batches isolated conflicts in both put and delete waves and recovered both stores."
            )
        print(
            f"Local batching recovered {count - len(held)} neighboring updates and isolated {len(held)} intent conflicts."
        )
        print(
            f"Local write batching recovered {count} increments in {hot_slots} slots and "
            f"{count} independent inserts chosen in {slots} slots on a cold majority."
        )
    finally:
        for node in nodes:
            node.kill(verify=False)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("binary", type=Path)
    parser.add_argument("--previous-binary", type=Path)
    scenario = parser.add_mutually_exclusive_group()
    scenario.add_argument("--native-first-only", action="store_true")
    scenario.add_argument("--five-voters", action="store_true")
    args = parser.parse_args()
    if args.five_voters and args.previous_binary:
        parser.error("--previous-binary requires the three-voter fixture")
    binary = args.binary.resolve()
    if args.previous_binary and args.previous_binary.resolve() == binary:
        parser.error("the previous and candidate executables must differ")
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="quepaxa-process-", dir=cache) as root:
        directory = Path(root).resolve()
        if args.five_voters:
            exercise_five_voters(binary, directory)
            raise SystemExit(0)
        if args.native_first_only:
            exercise_native_first_cuts(binary, args.previous_binary, directory)
            exercise_local_write_batches(binary, None, directory, native_first=True)
            raise SystemExit(0)
        exercise(binary, directory)
        exercise_stalled_voter(binary, directory)
        exercise_followers(binary, directory)
        exercise_membership(binary, directory)
        exercise_documents(binary, directory)
        exercise_host_placement(binary, directory)
        exercise_metadata_source_binding(binary, directory)
        exercise_metadata_voters(binary, directory)
        exercise_routed_table(binary, directory)
        exercise_table_reads(binary, directory)
        exercise_cross_shard(binary, directory)
        if args.previous_binary:
            exercise_mixed_votes(binary, args.previous_binary.resolve(), directory)
            print("Mixed-version native votes and cold recovery passed.")
        if int(os.environ.get("ANTFLY_TEST_QUEPAXA_LOCAL_BATCH", "1")) > 1:
            exercise_local_write_batches(binary, args.previous_binary, directory)
        exercise_native_first_cuts(binary, args.previous_binary, directory)
        exercise_local_write_batches(binary, None, directory, native_first=True)
    print(
        "Process recovery passed at reciprocal agent placement, metadata host placement, metadata and table voter enrollment, fenced metadata publication, vote, decision, application, document projection, native mutation, cross-shard decision delivery, history import and epoch activation boundaries."
    )
