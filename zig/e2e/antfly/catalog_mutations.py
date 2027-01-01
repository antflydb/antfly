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

"""Admission and observation for exclusively owned catalog test resources.

These helpers require an isolated fixture and a name no other actor mutates.
A transient response alone never authorizes replay of a catalog write.
"""

import time
from collections.abc import Callable

import requests

_OUTCOME = "X-Antfly-Raft-Mutation-Outcome"
_NOT_ADMITTED = "X-Antfly-Metadata-Mutation-Not-Admitted"


def _not_admitted(response):
    return (
        response.status_code == 503
        and response.headers.get(_NOT_ADMITTED, "").lower() == "true"
        and response.headers.get(_OUTCOME) in (None, "not-proposed-v1")
    )


def create_catalog_table(session, url, payload, timeout_s=30.0):
    """Retry only an explicit refusal, preserving a single request budget."""
    deadline = time.monotonic() + timeout_s
    remaining = timeout_s
    while True:
        response = session.request("POST", url, json=payload, timeout=remaining)
        if not _not_admitted(response) or deadline - time.monotonic() <= 1:
            return response
        time.sleep(1)
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return response


def mutate_owned_resource(
    session,
    url: str,
    *,
    method: str,
    verify: Callable[[dict], None],
    assert_alive: Callable[[], None],
    timeout_s: float = 30.0,
) -> None:
    """Create an absent resource or delete an observed, exclusively owned one.

    Once a write's outcome is unknown, only observations may finish the call.
    In particular, an absent read never permits another uncertain create.
    """
    assert method in {"POST", "DELETE"}
    deadline = time.monotonic() + timeout_s
    last = None
    submission = None

    def remaining():
        assert_alive()
        budget = deadline - time.monotonic()
        assert budget > 0, (
            "owned catalog mutation deadline exceeded",
            method,
            url,
            {"submission": submission},
            last.status_code if last is not None else None,
            last.text if last is not None else None,
        )
        return budget

    def pause(delay_s=0.1):
        time.sleep(min(delay_s, remaining()))

    # Establish ownership before submitting a mutation. Successful observation
    # after an uncertain POST cannot be borrowed from a pre-existing resource.
    while True:
        try:
            last = session.get(url, timeout=remaining())
        except (requests.Timeout, requests.ConnectionError):
            pause()
            continue
        if method == "POST" and last.status_code == 404:
            break
        if method == "DELETE" and last.status_code == 200:
            verify(last.json())
            break
        if last.status_code != 503:
            raise AssertionError(
                ("unexpected initial catalog state", last.status_code, last.text)
            )
        pause()

    while True:
        try:
            last = session.request(
                method, url, json={} if method == "POST" else None, timeout=remaining()
            )
        except (requests.Timeout, requests.ConnectionError) as exc:
            # Delivery is unknown. Do not replay even if the next GET is absent.
            submission = type(exc).__name__
            break
        outcome = last.headers.get(_OUTCOME)
        submission = (last.status_code, outcome)
        if last.ok or (last.status_code in (409, 503) and outcome == "unknown-v1"):
            break
        if _not_admitted(last) or (
            last.status_code == 503 and outcome == "not-applied-v1"
        ):
            # Proven rejections advertise Retry-After: 1. Avoid
            # hammering authority discovery during a persistence stall.
            pause(1.0)
            continue
        raise AssertionError(
            (
                "catalog mutation rejected",
                last.status_code,
                dict(last.headers),
                last.text,
            )
        )

    while True:
        try:
            last = session.get(url, timeout=remaining())
        except (requests.Timeout, requests.ConnectionError):
            pause()
            continue
        if method == "POST" and last.status_code == 200:
            verify(last.json())
            return
        if method == "DELETE" and last.status_code == 404:
            return
        if last.status_code not in (200, 404, 503):
            raise AssertionError(
                ("catalog observation failed", last.status_code, last.text)
            )
        pause()
