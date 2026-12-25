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

import json
import os
import sys
import time
from concurrent.futures import ThreadPoolExecutor

import pytest
from profile_execution import Darwin, Linux, capture, summarize


def test_unmatched_threads_and_cpu_resets():
    old = {0: ("waiting", 80, 10), 1: ("runnable", 20, 7)}
    new = {0: ("runnable", 90, 30), 1: ("waiting", 1, 1), 2: ("waiting", 25, 1)}
    assert summarize(old, new) == {
        "states": {"runnable": 1, "waiting": 2},
        "paired_threads": 1,
        "thread_cpu_ns": 10,
        "queue_samples": 1,
        "runqueue_ns": 20,
    }


def test_linux_thread_identity_and_redaction(tmp_path):
    source = Linux(os.getpid())
    source.root = tmp_path
    source.queue_enabled = True
    directory = tmp_path / "task" / "123"
    directory.mkdir(parents=True)
    (directory / "stat").write_text("123 (secret ) name) D " + "0 " * 18 + "321")
    (directory / "schedstat").write_text("98 34 5")
    sample = dict(source.threads())
    assert sample == {("123", 321, False): ("uninterruptible", 98, 34)}
    assert "secret" not in json.dumps(summarize({}, sample))


def test_identity_change_stops_before_reporting_other_process():
    class Restart:
        ids = iter((7, 7, 7, 7, 8))

        def identity(self):
            return next(self.ids)

        def threads(self):
            return []

    assert len(capture(Restart(), 60, 0, 2)) == 2


@pytest.mark.skipif(
    sys.platform not in ("linux", "darwin"), reason="requires native counters"
)
def test_live_sampling_cpu_and_waiting():
    def busy():
        end = time.monotonic() + 0.4
        while time.monotonic() < end:
            pass

    source = (Linux if sys.platform == "linux" else Darwin)(os.getpid())
    with ThreadPoolExecutor(2) as pool:
        pool.submit(time.sleep, 0.5)
        pool.submit(busy)
        samples = capture(source, 0.3, 25, 5)
    assert len(samples) <= 5
    assert any(s["thread_cpu_ns"] for s in samples)
    assert any(s["states"].get("waiting") for s in samples)
    if sys.platform == "darwin":
        assert all(s["runqueue_ns"] is None for s in samples)


def test_incident_sampler_freezes_first_stall_with_bounded_tail(tmp_path):
    from profile_execution import IncidentTrigger

    path = tmp_path / "execution.log"
    slow = b'{"event":"slow_operation","wall_ns":2,"inclusive_wall_ns":50,"query":"secret"}\n'
    path.write_bytes(slow)

    class Fixture:
        n = 0

        def identity(self):
            return 77

        def threads(self):
            self.n += 1
            with path.open("ab") as out:
                if self.n == 1:
                    out.write(b"x" * 18000 + slow)
                if self.n == 4:
                    out.write(slow[:-2])
                if self.n == 5:
                    out.write(slow[-2:] + slow)
            yield 42, ("waiting", self.n, None)

    with path.open("rb") as stream:
        fixture = Fixture()
        history = list(
            capture(fixture, 10, 0, 4, trigger=IncidentTrigger(stream, 50), after=2)
        )
    assert fixture.n == 7
    assert len(history) == 4
    assert [i for i, s in enumerate(history) if s.get("incident_observed")] == [1]
    assert "secret" not in json.dumps(history)
