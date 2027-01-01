# SPDX-License-Identifier: Apache-2.0
"""Exercise artifact worker takeover on a matched metadata and data cluster."""

import argparse
import http.client
import json
import signal
import tempfile
import threading
import time
import urllib.error
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from hosted_catalog_recovery import (
    definite_write_rejection,
    exercise_placed,
    json_request,
    json_response,
    unknown_stateless_conflict,
)


def submit_fixture_insert(batch_url, key, document, deadline):
    """Return the acknowledgment time or None for an uncertain outcome."""
    payload = {"inserts": {key: document}, "sync_level": "write"}
    unavailable = 0
    while (remaining := deadline - time.monotonic()) > 0:
        try:
            status, body = json_request(
                batch_url, "POST", payload, timeout=min(10, remaining)
            )
        except (OSError, http.client.HTTPException):
            break
        if status == 201:
            result = json.loads(body)
            assert result["status"] == "committed" and result["inserted"] == 1, result
            return time.monotonic(), unavailable
        unavailable += int(status == 503)
        if definite_write_rejection(status, body) is None:
            assert status in (503, 504) or unknown_stateless_conflict(status, body), (
                key,
                status,
                body,
            )
            break
        time.sleep(min(0.25, max(0, deadline - time.monotonic())))
    else:
        raise AssertionError(f"No write admitted for {key}")

    return None, unavailable


def write_during_failover(batch_url, node, count, deadline):
    acknowledgments = []
    pending = []
    unavailable = 0
    while len(acknowledgments) < count:
        # A suspended leader can still have the original request in its
        # queue. Continue with a different document after a lost reply.
        ordinal = len(acknowledgments) + len(pending)
        key = f"worker-load-{node}-{ordinal}"
        at, retries = submit_fixture_insert(
            batch_url, key, {"count": ordinal}, deadline
        )
        if at is None:
            pending.append(key)
        else:
            acknowledgments.append((key, at))
        unavailable += retries
        if len(acknowledgments) < count:
            time.sleep(0.35)
    return acknowledgments, pending, unavailable


class EmbeddingProbe:
    text = "provider work spanning a shard ownership change"
    index = "worker_vectors"
    document = "worker-probe"
    stale_vector = (1.0, 0.0, 0.0)
    replacement_vector = (0.0, 1.0, 0.0)

    def __init__(self):
        self.first_call = threading.Event()
        self.successor_call = threading.Event()
        self.release_first = threading.Event()
        self.first_delivered = threading.Event()
        self.lock = threading.Lock()
        self.first_node = None
        self.successor_node = None
        self.suspended_at = None
        self.successor_at = None
        probe = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                if self.path != "/v1/embeddings":
                    self.send_error(404)
                    return
                auth = self.headers.get("Authorization", "")
                if not auth.startswith("Bearer worker-voter-"):
                    self.send_error(401)
                    return
                node = int(auth.removeprefix("Bearer worker-voter-"))
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                inputs = body["input"]
                original_owner = probe.text in inputs and probe.record_call(node)
                if original_owner and not probe.release_first.wait(55):
                    self.send_error(504)
                    return
                vector = (
                    probe.stale_vector if original_owner else probe.replacement_vector
                )
                payload = json.dumps(
                    {
                        "data": [
                            {"index": index, "embedding": vector}
                            for index in range(len(inputs))
                        ]
                    }
                ).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                try:
                    self.wfile.write(payload)
                except (BrokenPipeError, ConnectionResetError):
                    return
                if original_owner:
                    probe.first_delivered.set()

            def log_message(self, *_):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.release_first.set()
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)

    @staticmethod
    def environment(node):
        return {"OPENAI_API_KEY": f"worker-voter-{node}"}

    def record_call(self, node):
        with self.lock:
            if self.first_node is None:
                self.first_node = node
                self.first_call.set()
            if node == self.first_node:
                return True
            if self.successor_node is None:
                self.successor_node = node
                self.successor_at = time.monotonic()
                self.successor_call.set()
            return False

    def wait_for_vector(self, api, vector, expected, timeout=25):
        deadline = time.monotonic() + timeout
        query = {
            "embeddings": {self.index: vector},
            "indexes": [self.index],
            "distance_under": 0.1,
            "limit": 10,
        }
        last = None
        while (remaining := deadline - time.monotonic()) > 0:
            try:
                status, body = json_request(
                    api + "/db/v1/tables/placed/query",
                    "POST",
                    query,
                    timeout=min(8, remaining),
                )
                last = status, body
                if status == 200:
                    (result,) = json.loads(body)["responses"]
                    status = result["status"]
                    if status == 200:
                        hits = (result.get("hits") or {}).get("hits")
                        assert isinstance(hits, list), result
                        found = any(hit["_id"] == self.document for hit in hits)
                        # The replacement can take time to index. Observing
                        # the old owner's result even once violates its fence.
                        if not expected:
                            assert not found, f"Observed stale vector on {api}"
                            return
                        if found:
                            return
                if status not in (200, 503, 504):
                    raise AssertionError(f"Vector query rejected on {api}: {last}")
            except (urllib.error.URLError, TimeoutError, ConnectionError) as err:
                last = err
            time.sleep(min(0.15, max(0, deadline - time.monotonic())))
        raise AssertionError(
            f"Vector visibility on {api} differed from {expected}: {last}"
        )

    def run(self, processes, apis, authoritative_indexes):
        voter = min(apis)
        table_path = "/db/v1/tables/placed"
        index_path = f"{table_path}/indexes/{self.index}"
        batch_path = f"{table_path}/batch"

        def check_index_mutation(status, body, present):
            ambiguous = (
                status == 409
                and json.loads(body)["error"] == "metadata_mutation_outcome_unknown"
            )
            assert status == 201 or ambiguous, (status, body)
            deadline = time.monotonic() + 10
            while True:
                indexes = authoritative_indexes()
                if (self.index in indexes) == present:
                    if ambiguous:
                        print(
                            "Confirmed an ambiguous index mutation through the authoritative catalog.",
                            flush=True,
                        )
                    return
                assert time.monotonic() < deadline, (status, body, indexes)
                time.sleep(0.25)

        def read_row(node, key, *, wait_for_row=False, allow_absent=False):
            uri = apis[node] + table_path + f"/documents/{key}?consistency=read_index"
            deadline = time.monotonic() + 18
            while True:
                try:
                    status, body = json_request(uri, "GET", timeout=4)
                    if status == 404 and allow_absent:
                        assert body == b"not found", body
                        return None
                    if status not in (503, 504) and not (
                        wait_for_row and status == 404
                    ):
                        assert status == 200, (status, body)
                        return json.loads(body)
                    last = status, body
                except (urllib.error.URLError, TimeoutError, ConnectionError) as err:
                    last = err
                assert time.monotonic() < deadline, (key, last)
                time.sleep(0.25)

        def seed_row(node, key, document):
            at, unavailable = submit_fixture_insert(
                apis[node] + batch_path, key, document, time.monotonic() + 15
            )
            if at is None:
                # No other writer uses the fixture's fresh seed key.
                row = read_row(node, key, wait_for_row=True)
                assert all(row[name] == value for name, value in document.items()), row
            return unavailable

        # Establish all serving paths before asking the provider to hold work.
        # The original voter can be suspended as soon as that work starts.
        warmup_unavailable = sum(
            seed_row(node, f"worker-warmup-{node}", {"count": 0}) for node in apis
        )
        status, body = json_request(
            apis[voter] + index_path,
            "POST",
            {
                "type": "embeddings",
                "field": "body",
                "dimension": 3,
                "distance_metric": "cosine",
                "embedder": {
                    "provider": "openai",
                    "model": "text-embedding-3-small",
                    "url": f"http://127.0.0.1:{self.server.server_port}/v1",
                },
            },
            timeout=35,
        )
        check_index_mutation(status, body, present=True)
        seed_unavailable = seed_row(
            voter,
            self.document,
            {"count": 0, "body": self.text},
        )
        assert self.first_call.wait(65), "No voter sent the first provider request"
        owner = self.first_node
        assert owner in processes, owner
        others = [node for node in apis if node != owner]
        writes_per_voter = 8

        owner_process = processes[owner]
        suspended = False
        with ThreadPoolExecutor(max_workers=len(others)) as executor:
            try:
                with self.lock:
                    assert self.successor_node is None, (
                        f"Voter {self.successor_node} requested the document before "
                        f"voter {owner} was suspended"
                    )
                    owner_process.send_signal(signal.SIGSTOP)
                    suspended = True
                    self.suspended_at = time.monotonic()
                print(
                    f"Suspended voter {owner} with its provider response pending.",
                    flush=True,
                )
                writers = [
                    executor.submit(
                        write_during_failover,
                        apis[node] + batch_path,
                        node,
                        writes_per_voter,
                        self.suspended_at + 35,
                    )
                    for node in others
                ]
                assert self.successor_call.wait(30), (
                    "Surviving voters did not take over embedding work"
                )
                assert self.successor_node in others, self.successor_node
                print(
                    f"Voter {self.successor_node} began replacement inference.",
                    flush=True,
                )
                self.wait_for_vector(
                    apis[self.successor_node], self.replacement_vector, True
                )
                write_results = [writer.result() for writer in writers]
                acknowledgments = [ack for acks, _, _ in write_results for ack in acks]
                pending = [key for _, keys, _ in write_results for key in keys]
                unavailable = sum(count for _, _, count in write_results)
            finally:
                if suspended and owner_process.poll() is None:
                    owner_process.send_signal(signal.SIGCONT)
                self.release_first.set()
        assert self.successor_at is not None
        takeover_gap = self.successor_at - self.suspended_at
        during_gap = sum(
            self.suspended_at <= at < self.successor_at for _, at in acknowledgments
        )
        suspended_writes = sum(self.suspended_at <= at for _, at in acknowledgments)
        assert suspended_writes == writes_per_voter * len(others), acknowledgments
        acknowledged = [key for key, _ in acknowledgments]
        assert self.first_delivered.wait(5), (
            "The delayed provider response was never delivered"
        )

        # Check the resumed voter first. A later successful repair cannot
        # undo an observable publication by the suspended worker.
        for node in (owner, *others):
            self.wait_for_vector(apis[node], self.stale_vector, False)
            self.wait_for_vector(apis[node], self.replacement_vector, True)
        for key in acknowledged:
            row = read_row(self.successor_node, key)
            assert row["count"] == int(key.rsplit("-", 1)[1]), (key, row)
        visible = 0
        for key in pending:
            # A negative read does not exclude later commitment. Once one
            # voter sees the write, subsequent strong reads must see it too.
            found = False
            for node in apis:
                row = read_row(node, key, allow_absent=not found)
                if row is not None:
                    assert row["count"] == int(key.rsplit("-", 1)[1]), (key, row)
                    found = True
            visible += int(found)
        # Recheck after the strong row reads to catch a delayed publication.
        for api in apis.values():
            self.wait_for_vector(api, self.stale_vector, False)
        print(
            f"Worker moved from voter {owner} to {self.successor_node} in "
            f"{takeover_gap:.2f}s, with {suspended_writes} writes acknowledged "
            f"while the owner was suspended, {during_gap} before the successor called the provider, "
            f"and {unavailable} HTTP 503 responses during the write workload "
            f"({warmup_unavailable + seed_unavailable} during setup). "
            f"Strong reads observed {visible} of {len(pending)} uncertain writes after resume.",
            flush=True,
        )

        deadline = time.monotonic() + 20
        superseded = 0
        while True:
            status, body, headers = json_response(
                apis[self.successor_node] + index_path, "DELETE", timeout=10
            )
            if (
                status != 503
                or headers.get("X-Antfly-Raft-Mutation-Outcome") != "not-applied-v1"
            ):
                break
            assert self.index in authoritative_indexes(), body
            assert time.monotonic() < deadline, (status, body)
            superseded += 1
            time.sleep(1)
        check_index_mutation(status, body, present=False)
        print(
            f"Removed the vector index through the public API after {superseded} proven rejections.",
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metadata_binary", type=Path)
    parser.add_argument("data_binary", type=Path)
    parser.add_argument("--backend", choices=("raft", "quepaxa"), default="quepaxa")
    parser.add_argument(
        "--root", type=Path, help="Preserve test data and logs in an empty directory"
    )
    args = parser.parse_args()

    def run(root):
        with EmbeddingProbe() as probe:
            exercise_placed(
                args.metadata_binary.resolve(),
                root,
                data_binary=args.data_binary.resolve(),
                metadata_backend=args.backend,
                quepaxa_data=args.backend == "quepaxa",
                worker_probe=probe,
            )

    if args.root is not None:
        args.root.mkdir(parents=True, exist_ok=True)
        if any(args.root.iterdir()):
            parser.error("--root must be empty")
        run(args.root.resolve())
    else:
        with tempfile.TemporaryDirectory(
            prefix=f"{args.backend}-hosted-worker-"
        ) as root:
            run(Path(root))
