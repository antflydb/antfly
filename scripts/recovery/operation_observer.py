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

"""Fresh authenticated observations over a local operator-owned mailbox.

Public plans pin the observation secret by digest. No service credential,
raw error, or durable authority to administer a process enters the mailbox.
Each adapter has its own authentication domain and supplies a read-only
capture callback for one challenge. A response never admits another turn.
"""

import hashlib
import hmac
import json
import os
import re
import secrets
import threading
import time
from contextlib import contextmanager, suppress
from copy import deepcopy
from dataclasses import dataclass
from pathlib import Path

from managed_lifecycle import read_secret

from .authority import pin_file, read_bytes
from .evidence import (
    canonical_json_sha256 as digest,
    publish_checkpoint_bytes,
    unique_fields,
)
from .operations import ObservationUnavailable, require

SAMPLE_NS = 10_000_000_000


def plan_digest(adapter, ctx):
    return digest(
        dict(
            version=1,
            operation=adapter.operation,
            operation_id=ctx.operation_id,
            backend=adapter.backend,
            spec=adapter.spec,
            limits=dict(
                max_rows=ctx.max_rows,
                memory_bytes=ctx.memory_bytes,
                max_bytes=ctx.max_bytes,
                concurrency=1,
            ),
        )
    )


@contextmanager
def mailbox(spec):
    path = Path(spec["observer_dir"])
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
    try:
        info = os.fstat(fd)
        require(
            info.st_uid == os.geteuid()
            and not info.st_mode & 0o077
            and path.resolve(strict=True) == path,
            "expected a private observation directory",
        )
        secret = read_secret(spec["observer_secret"])
        require(
            hashlib.sha256(secret).hexdigest() == spec["observer_sha256"],
            "observer key changed",
        )
        yield path, fd, secret
    finally:
        os.close(fd)


def _check_response(body, limit):
    """Charge the exact JSON envelope, including the fixed-width MAC."""

    # iterencode can produce a whole string as one token. Bound input
    # scalars first so a single value cannot allocate an oversized copy
    # before the exact escaped byte count is checked. Count keys, too.
    def preflight(item, remaining):
        if isinstance(item, str):
            remaining -= len(item) + 2
        elif isinstance(item, (list, tuple, dict)):
            # Even an empty container takes two bytes. Reserve separators
            # before walking its children, without copying the container.
            remaining -= 2 + max(0, len(item) - 1)
            if isinstance(item, dict):
                remaining -= len(item)
                for key, value in item.items():
                    remaining = preflight(key, remaining)
                    remaining = preflight(value, remaining)
            else:
                for child in item:
                    remaining = preflight(child, remaining)
        else:
            remaining -= 1
        if remaining < 0:
            raise ObservationUnavailable("observation exceeds response budget")
        return remaining

    envelope = [body, "0" * 64]
    try:
        preflight(envelope, limit)
    except RecursionError as exc:
        raise ObservationUnavailable("invalid observation nesting") from exc
    encoder = json.JSONEncoder(separators=(",", ":"), allow_nan=False)
    for token in encoder.iterencode(envelope):
        limit -= len(token)
        if limit < 0:
            raise ObservationUnavailable("observation exceeds response budget")


@dataclass(frozen=True)
class Observer:
    domain: bytes
    max_response_bytes: int = 16 << 20
    memory_divisor: int = 32

    def response_limit(self, memory_bytes):
        return min(self.max_response_bytes, memory_bytes // self.memory_divisor)

    def mac(self, key, purpose, body):
        return hmac.digest(
            key, self.domain + purpose + b"\0" + digest(body).encode(), "sha256"
        ).hex()

    def seal(self, key, purpose, body):
        return json.dumps(
            [body, self.mac(key, purpose, body)], separators=(",", ":")
        ).encode()

    def open(self, key, purpose, path, limit):
        raw = read_bytes(pin_file(path), limit=limit)
        message = json.loads(raw, object_pairs_hook=unique_fields)
        require(
            type(message) is list and len(message) == 2, "invalid operation observation"
        )
        body, tag = message
        require(
            type(tag) is str
            and tag.isascii()
            and hmac.compare_digest(tag, self.mac(key, purpose, body)),
            "unauthenticated operation observation",
        )
        return body

    def receive(self, spec, challenge, limit, check):
        with mailbox(spec) as (path, fd, secret):
            request = path / ("request-" + challenge["nonce"])
            response = path / ("reply-" + challenge["nonce"])
            publish_checkpoint_bytes(
                fd, request, self.seal(secret, b"request", challenge)
            )
            try:
                while True:
                    check()
                    if time.monotonic_ns() >= challenge["deadline"]:
                        raise TimeoutError("operation observer unavailable")
                    try:
                        received = self.open(secret, b"response", response, limit)
                    except FileNotFoundError:
                        time.sleep(0.01)
                    else:
                        require(
                            os.path.samestat(path.lstat(), os.fstat(fd)),
                            "observer directory changed",
                        )
                        return received
            finally:
                for item in (request, response):
                    with suppress(FileNotFoundError):
                        os.unlink(item.name, dir_fd=fd)

    def sample(
        self,
        adapter,
        ctx,
        limit=None,
        *,
        observe=None,
        approved=None,
        deadline=None,
        restore_position=None,
    ):
        ctx.check()
        budget = self.response_limit(ctx.memory_bytes)
        if limit is not None:
            require(type(limit) is int and limit > 0, "invalid observation limit")
            budget = min(budget, limit)
        now = time.monotonic_ns()
        cutoff = min(int(ctx.deadline * 1e9), now + SAMPLE_NS)
        if deadline is not None:
            require(type(deadline) is int, "invalid observation deadline")
            cutoff = min(cutoff, deadline)
        if cutoff <= now:
            raise TimeoutError("operation observation expired")
        challenge = dict(
            nonce=secrets.token_hex(32),
            plan=approved or plan_digest(adapter, ctx),
            phase=ctx.phase,
            deadline=cutoff,
        )
        if restore_position is not None:
            challenge["job_id"], challenge["cursor"] = restore_position
        if observe is None:
            response = self.receive(adapter.spec, challenge, budget, ctx.check)
        else:
            response = observe(deepcopy(challenge))
            _check_response(response, budget)
            response = deepcopy(response)
        require(
            type(response) is list
            and len(response) == 2
            and response[0] == digest(challenge)
            and time.monotonic_ns() < challenge["deadline"],
            "stale or replayed operation observation",
        )
        ctx.check()
        if response[1] is None:
            raise ObservationUnavailable("fresh observation unavailable")
        return response[1]

    @contextmanager
    def serve(self, plan, capture, *, seal=None, observation_error=None):
        """Only accept challenges scoped to the immutable approved plan."""
        seal = seal or self.seal
        spec = deepcopy(plan["spec"])
        approved = digest(plan)
        budget = self.response_limit(plan["limits"]["memory_bytes"])
        stop = threading.Event()

        def serve(path, fd, key):
            while not stop.wait(0.01):
                for request in path.glob("request-*"):
                    if not re.fullmatch("request-[0-9a-f]{64}", request.name):
                        continue
                    response = request.with_name("reply-" + request.name[8:])
                    if response.exists():
                        continue
                    try:
                        challenge = self.open(key, b"request", request, 2048)
                        remaining = challenge["deadline"] - time.monotonic_ns()
                        if (
                            challenge["plan"] != approved
                            or challenge["nonce"] != request.name[8:]
                            or not 0 < remaining <= SAMPLE_NS
                        ):
                            continue
                        binding = digest(challenge)
                        try:
                            sample = capture(deepcopy(challenge))
                            _check_response([binding, sample], budget)
                        except Exception as exc:
                            # Diagnostics stay inside the operator process. No
                            # service response, credentials or raw errors reach disk.
                            if observation_error is not None:
                                with suppress(Exception):
                                    observation_error(exc)
                            sample = None
                        if (
                            not request.exists()
                            or time.monotonic_ns() >= challenge["deadline"]
                        ):
                            continue
                        data = seal(key, b"response", [binding, sample])
                        if (
                            len(data) <= budget
                            and time.monotonic_ns() < challenge["deadline"]
                        ):
                            publish_checkpoint_bytes(fd, response, data)
                    except (
                        FileNotFoundError,
                        FileExistsError,
                        ValueError,
                        TypeError,
                        KeyError,
                    ):
                        # The claimant may have left or cancelled during collection.
                        continue

        with mailbox(spec) as (path, fd, key):
            worker = threading.Thread(target=serve, args=(path, fd, key), daemon=True)
            worker.start()
            try:
                yield
            finally:
                stop.set()
                worker.join()
