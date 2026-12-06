# SPDX-License-Identifier: Apache-2.0
"""Drive real WAL-backed replicas over stdio and kill them at durable boundaries."""

import json
import os
from pathlib import Path
import select
import shutil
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
    def __init__(self, binary, root, node, group=162):
        self.binary = binary
        self.root = root / str(node)
        self.root.mkdir()
        self.group = group
        self.node = node
        self.process = None
        self.url = None
        self.buffer = b""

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


def exercise_cross_shard(binary, directory):
    # Two physical tables, each with an independent WAL and three HTTP voters.
    groups = {}
    for table, group in (("docs", 162), ("ledger", 163)):
        root = directory / f"transaction-{group}"
        root.mkdir()
        groups[table] = [Replica(binary, root, i, group) for i in range(3)]
    routes = {
        "table2:00000004:docs:162": "docs",
        "table2:00000006:ledger:163": "ledger",
    }
    members = list(routes)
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

    def recovery_commands(owner, number):
        # Recovery consumes a fresh observation from the durable coordinator.
        # Unknown, pending and noncoordinator records cannot authorize a send.
        state = record(owner, number)
        if not state["coordinator"] or state["status"] not in ("committed", "aborted"):
            return []
        actions = []
        for participant in state["unresolved"]:
            table = routes[participant]
            resolve = command(
                table,
                10 * number + 4,
                number,
                "resolve",
                status=state["status"],
                commit_version=str(state["commit_version"]),
            )
            ack = command(
                "docs",
                10 * number + 5,
                number,
                "acknowledge",
                participant=participant,
            )
            actions.append((table, resolve, ack))
        return actions

    try:
        for table, nodes in groups.items():
            start(table, *nodes)
        b.check(f"txn {1:032x}", "error TxnNotFound")
        for number, decision in ((1, "committed"), (2, "aborted")):
            docs_base, ledger_base = (number - 1) * 4, (number - 1) * 3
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
            expect(recovery_commands(b, number), [])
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
            start("docs", c)
            decision_record = record(b, number)
            expect(decision_record["status"], decision)
            expect(decision_record["unresolved"], [members[1]])
            version = decision_record["commit_version"]
            if decision == "committed":
                expect(version, 201)
            expect(record(y, number)["status"], "pending")
            table, resolve, ack = recovery_commands(b, number)[0]
            expect(table, "ledger")

            # The participant has applied the decision, but the coordinator
            # has received neither a reply nor an acknowledgement.
            y.kill()
            z.kill()
            x.check(resolve, "error QuorumUnavailable")
            expect(record(b, number)["unresolved"], [members[1]])
            start("ledger", y, z)
            x.check("arm document", "armed")
            x.check(resolve, "cut document")
            x.kill()
            for peer in (b, c, y, z):
                peer.kill()
            start("docs", a, c)
            start("ledger", y, z)
            expect(recovery_commands(c, number), [(table, resolve, ack)])
            y.check(resolve, f"ok {ledger_base + 3}")
            expect(record(y, number)["status"], decision)
            expect(recovery_commands(y, number), [])
            c.check(ack, f"ok {docs_base + 4}")
            c.check(ack, f"ok {docs_base + 4}")
            start("docs", b)
            start("ledger", x)
            for peer in (a, b, c):
                durable = record(peer, number)
                expect(durable["coordinator"], True)
                expect(durable["status"], decision)
                expect(durable["commit_version"], version)
                expect(durable["unresolved"], [])
                expect(row(peer), 10)
            for peer in (x, y, z):
                participant = record(peer, number)
                expect(participant["status"], decision)
                expect(participant["commit_version"], version)
                expect(row(peer), 100)
    finally:
        for nodes in groups.values():
            for peer in nodes:
                peer.kill(verify=False)


if __name__ == "__main__":
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="quepaxa-process-", dir=cache) as root:
        binary = Path(sys.argv[1]).resolve()
        directory = Path(root).resolve()
        exercise(binary, directory)
        exercise_membership(binary, directory)
        exercise_documents(binary, directory)
        exercise_cross_shard(binary, directory)
    print(
        "Process recovery passed at vote, decision, application, document projection, native mutation, cross-shard decision delivery, history import and epoch activation boundaries."
    )
