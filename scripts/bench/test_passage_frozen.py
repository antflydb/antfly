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
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from passage_frozen import FrozenReads
from passage_lifecycle import LifecycleProbes


def entry(i):
    ident = f"private-id-{i}"

    def call():
        return 200, dict(
            status=200,
            hits=dict(
                hits=[
                    dict(
                        _id=ident,
                        _source=dict(tenant="private-tenant", page="private-page"),
                    )
                ]
            ),
        )

    return call, "private-tenant", [(ident, "private-page")]


class FrozenTest(unittest.TestCase):
    def test_fixed_schedule(self):
        entries = [entry(i) for i in range(408)]
        entries[2] = (lambda: (503, {}), *entries[2][1:])
        entries[3] = (entries[3][0], "other", entries[3][2])
        entries[4] = (entry(6)[0], *entries[4][1:])
        entries[5] = (*entries[5][:2], [("private-id-5", "wrong")])

        def timeout():
            raise TimeoutError("private-data")

        entries[7] = (timeout, *entries[7][1:])
        frozen = FrozenReads(entries)
        self.assertTrue(frozen.read(408)["match"])

        # Advance a virtual clock through the real scheduler. One slot is
        # exactly one period late. Drain workers before the next arrival.
        now = [0.0]

        def wait(stop, due, timer):
            now[0] = due + (0.5 if due == 0.5 else 0.0)
            return False

        from concurrent.futures import Future

        def inline(pool, f, *args):
            future = Future()
            future.set_result(f(*args))
            return future

        with (
            TemporaryDirectory() as td,
            patch("passage_lifecycle._wait_until", wait),
            patch("passage_lifecycle.time.monotonic", lambda: now[0]),
            patch("passage_lifecycle.ThreadPoolExecutor.submit", inline),
        ):
            path = Path(td) / "events"
            report = frozen.serving_only(path)
            self.assertEqual(report["successful"], 402)
            self.assertFalse(report["passed"])
            self.assertEqual(report["http_503"], 1)
            self.assertEqual(report["skips"], {"scheduler_late": 1})
            self.assertEqual(
                report["failures"],
                dict(http=1, scope=1, ranking=1, projection=1, timeout=1),
            )
            data = path.read_text()
            self.assertNotIn("private", data)
            self.assertEqual(
                [e["slot"] for e in map(json.loads, data.splitlines()) if "slot" in e],
                [0, *range(2, 408)],
            )

    def test_preflight(self):
        with self.assertRaises(ValueError):
            FrozenReads([entry(1)] * 407)
        with self.assertRaises(ValueError):
            FrozenReads([(*entry(1)[:2], entry(1)[2] * 2)] * 408)
        with self.assertRaises(ValueError):
            LifecycleProbes(None, frozen=FrozenReads([entry(1)] * 408))

    def test_committed_batches_only(self):
        from passage_frozen import FrozenWrites

        vec = [1] * 768
        doc = dict(tenant="a", page=1, _embeddings=dict(vec=vec))

        def batches():
            for i in range(128):
                yield {str(i * 128 + j): doc for j in range(128)}

        marker = dict(tenant="a", page=1, id="16383", vec=vec)
        calls = []

        def post(payload):
            calls.append(json.loads(payload)["sync_level"])
            return 200, dict(status="committed" if len(calls) < 3 else "pending")

        first = next(batches())
        first[1] = first.pop("0")  # Collides with "1" on the wire.
        with self.assertRaisesRegex(ValueError, "invalid or reused batch"):
            FrozenWrites(post, [first], marker)

        write = FrozenWrites(post, batches(), marker)
        with self.assertRaises(RuntimeError):
            write()
        self.assertEqual(calls, ["write"] * 3)
        self.assertEqual(write.report["acknowledged_rows"], 256)
        with self.assertRaises(RuntimeError):
            write()
