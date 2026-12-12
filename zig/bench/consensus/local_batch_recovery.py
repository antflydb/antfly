# SPDX-License-Identifier: Apache-2.0
"""Recover a local write cohort after the proposer loses both follower replies."""

import argparse
from http.client import HTTPConnection, HTTPException
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from pathlib import Path
import re
import tempfile
from threading import Event, Lock, Thread
from urllib.parse import urlsplit

from native_row_comparison import batch_body, start, write
from process_recovery import Replica, expect


KEY = re.compile(rb"b-durable-[0-9]{3}")
SLOT = slice(37, 45)
REQUEST_STEP = slice(77, 85)
PROPOSAL = slice(85, 122)
SUBMITTED = slice(93, 130)
FIRST = slice(130, 167)


class Cohort:
    def __init__(self, minimum_size):
        self.minimum_size = minimum_size
        self.lock = Lock()
        self.ready = Event()
        self.release = Event()
        self.voters = {}
        self.captured = None

    def hold_vote(self, voter, request, status, reply):
        if (
            voter == 0
            or status != 200
            or not request.startswith(b"QPN1\x01")
            or not reply.startswith(b"QPN1\x02")
            or request[SLOT] != reply[SLOT]
            or request[REQUEST_STEP] != reply[REQUEST_STEP]
            or not request[PROPOSAL] == reply[SUBMITTED] == reply[FIRST]
        ):
            return
        keys = tuple(sorted(set(KEY.findall(request))))
        if len(keys) < self.minimum_size:
            return
        identity = (int.from_bytes(request[SLOT], "little"), keys)
        with self.lock:
            voters = self.voters.setdefault(identity, set())
            voters.add(voter)
            if voters == {1, 2} and self.captured is None:
                self.captured = identity
                self.ready.set()
        self.release.wait()


class Relay(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def do_POST(self):
        request = self.rfile.read(int(self.headers["Content-Length"]))
        remote = HTTPConnection(urlsplit(self.server.target).netloc, timeout=5)
        try:
            remote.request(
                "POST",
                self.path,
                request,
                {"Content-Type": self.headers["Content-Type"]},
            )
            response = remote.getresponse()
            body, status = response.read(), response.status
        except (OSError, HTTPException):
            body, status = b"", 503
        finally:
            remote.close()
        self.server.cohort.hold_vote(self.server.voter, request, status, body)
        try:
            self.send_response(status)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def log_message(self, *args):
        pass


def exercise(
    candidate, recovery_binary, root, local_batch_limit, minimum_size, native_first
):
    nodes = [
        Replica(
            candidate,
            root,
            voter,
            local_batch_limit=local_batch_limit,
            native_first=native_first,
        )
        for voter in range(3)
    ]
    cohort = Cohort(minimum_size)
    relays = []
    try:
        for voter, node in enumerate(nodes):
            node.start("table-create")
            relay = ThreadingHTTPServer(("127.0.0.1", 0), Relay)
            relay.target, relay.voter, relay.cohort = node.url, voter, cohort
            relays.append(relay)
            Thread(target=relay.serve_forever, daemon=True).start()
        routes = " ".join(f"http://127.0.0.1:{relay.server_port}" for relay in relays)
        for node in nodes:
            node.check(routes, "configured")

        leader = nodes[0]
        write(leader, {"inserts": {"a-warmup": {"count": 0}}})
        clients = 2 * local_batch_limit if local_batch_limit > 16 else 32
        leader.send(f"batch-stream docs {clients} {2 * clients}")
        for i in range(2 * clients):
            leader.send(batch_body({"inserts": {f"b-durable-{i:03d}": {"count": i}}}))
        if not cohort.ready.wait(10):
            raise AssertionError(
                f"both follower votes for a cohort of at least {minimum_size} rows were not captured"
            )
        slot, keys = cohort.captured
        # Both durable votes are still held by the relay at the crash.
        leader.kill()
        cohort.release.set()

        for node in nodes[1:]:
            node.kill()
            node.binary = recovery_binary
        start(nodes, (1, 2))
        recovered = json.loads(nodes[1].request("read", retry_writer=True))
        if recovered["cursor"] < slot:
            raise AssertionError(
                f"cold majority stopped before the cohort at slot {slot}"
            )
        for key in keys:
            document = key.decode()
            expected = {"count": int(key[-3:])}
            expect(
                json.loads(nodes[1].request(f"lookup read_index {document}")), expected
            )
            if native_first:
                expect(json.loads(nodes[1].request(f"raw-row {document}")), expected)
        print(f"Cold majority recovered all {len(keys)} rows at slot {slot}.")
    finally:
        cohort.release.set()
        for node in nodes:
            node.kill(verify=False)
        for relay in relays:
            relay.shutdown()
            relay.server_close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("--previous-binary", type=Path)
    parser.add_argument("--local-batch-limit", type=int, default=4)
    parser.add_argument("--minimum-cohort-size", type=int, default=2)
    parser.add_argument("--native-first", action="store_true")
    args = parser.parse_args()
    if not 2 <= args.minimum_cohort_size <= args.local_batch_limit <= 32:
        parser.error("expected 2 <= minimum cohort size <= local batch limit <= 32")
    binary = args.binary.resolve()
    recovery_binary = args.previous_binary.resolve() if args.previous_binary else binary
    cache = Path(".zig-cache")
    cache.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix="quepaxa-local-batch-recovery-", dir=cache
    ) as root:
        exercise(
            binary,
            recovery_binary,
            Path(root).resolve(),
            args.local_batch_limit,
            args.minimum_cohort_size,
            args.native_first,
        )


if __name__ == "__main__":
    main()
