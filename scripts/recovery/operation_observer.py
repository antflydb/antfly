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

from . import operation_control
from .authority import pin_file, read_bytes
from .evidence import (
    RecoveryDeadlineExceeded,
    canonical_json_sha256 as digest,
    file_generation,
    publish_checkpoint_bytes,
    unique_fields,
)
from .operations import ObservationUnavailable, require

SAMPLE_NS = 10_000_000_000


def _limits(ctx):
    return dict(
        max_rows=ctx.max_rows,
        memory_bytes=ctx.memory_bytes,
        max_bytes=ctx.max_bytes,
        concurrency=1,
    )


def plan_digest(adapter, ctx):
    return digest(
        dict(
            version=1,
            operation=adapter.operation,
            operation_id=ctx.operation_id,
            backend=adapter.backend,
            spec=adapter.spec,
            limits=_limits(ctx),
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


def _publish(fd, path, data, check):
    """A transient request or reply must not survive a rejected directory sync."""
    check()
    try:
        publish_checkpoint_bytes(fd, path, data, check_current=check)
    except FileExistsError:
        raise
    except BaseException:
        # A nonce is private to this observation. Unlike a durable progress
        # cursor, an ambiguous publication must be withdrawn, never resumed.
        with suppress(FileNotFoundError):
            os.unlink(path.name, dir_fd=fd)
        raise


def _check_response(body, limit):
    """Charge the exact JSON envelope, including the fixed-width MAC."""
    envelope = [body, "0" * 64]
    try:
        for _ in operation_control.report_chunks(
            envelope, limit, separators=(",", ":")
        ):
            pass
    except operation_control.ReportTooLarge as exc:
        raise ObservationUnavailable("observation exceeds response budget") from exc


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

            def active():
                check()
                if time.monotonic_ns() >= challenge["deadline"]:
                    raise TimeoutError("operation observer unavailable")
                require(
                    os.path.samestat(path.lstat(), os.fstat(fd)),
                    "observer directory changed",
                )

            _publish(fd, request, self.seal(secret, b"request", challenge), active)
            try:
                while True:
                    active()
                    try:
                        received = self.open(secret, b"response", response, limit)
                    except FileNotFoundError:
                        time.sleep(0.01)
                    else:
                        active()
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
            with operation_control.admitted(
                min(ctx.deadline, cutoff / 1e9), _limits(ctx), disposable_readers=True
            ):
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
        limits = deepcopy(plan["limits"])
        operation_control.validate_limits(limits)
        approved = digest(plan)
        budget = self.response_limit(limits["memory_bytes"])
        stop = threading.Event()

        def respond(path, fd, key, request, response):
            def generation():
                return file_generation(
                    os.stat(request.name, dir_fd=fd, follow_symlinks=False)
                )

            claim = generation()
            challenge = self.open(key, b"request", request, 2048)
            if (
                challenge["plan"] != approved
                or challenge["nonce"] != request.name[8:]
                or type(challenge["deadline"]) is not int
                or not 0 < challenge["deadline"] - time.monotonic_ns() <= SAMPLE_NS
            ):
                return

            def withdrawn():
                try:
                    return (
                        stop.is_set()
                        or not os.path.samestat(path.lstat(), os.fstat(fd))
                        or claim != generation()
                    )
                except FileNotFoundError:
                    return True

            # The operator thread has no caller context. Rebind the approved
            # limits and make withdrawal observable inside chunked reads.
            with operation_control.admitted(
                challenge["deadline"] / 1e9,
                limits,
                disposable_readers=True,
                cancelled=withdrawn,
            ) as turn:
                binding = digest(challenge)
                try:
                    sample = capture(deepcopy(challenge))
                    _check_response([binding, sample], budget)
                except Exception as exc:
                    turn.check()
                    # Diagnostics stay inside the operator process.
                    if observation_error is not None:
                        with suppress(Exception):
                            observation_error(exc)
                    sample = None
                turn.check()
                data = seal(key, b"response", [binding, sample])
                if len(data) <= budget:
                    _publish(fd, response, data, turn.check)

        def serve(path, fd, key):
            while not stop.wait(0.01):
                for request in path.glob("request-*"):
                    if not re.fullmatch("request-[0-9a-f]{64}", request.name):
                        continue
                    response = request.with_name("reply-" + request.name[8:])
                    if response.exists():
                        continue
                    try:
                        respond(path, fd, key, request, response)
                    except (
                        InterruptedError,
                        RecoveryDeadlineExceeded,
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
