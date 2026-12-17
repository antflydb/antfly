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

import threading
import unittest
from unittest.mock import Mock

from read_ocr_jobs import read_job, run_window, transport


class JobTests(unittest.TestCase):
    def test_slow_page_does_not_hold_up_next_page(self):
        release = threading.Event()
        seen = []

        def process(index, page, stop):
            if index == 0:
                self.assertTrue(release.wait(5))
            elif index == 2:
                release.set()
            seen.append((index, page))

        run_window(["a", "b", "c"], 2, process)
        self.assertEqual(sorted(seen), list(enumerate("abc")))
        with self.assertRaises(ValueError):
            run_window([], 4, process)

    def test_poll_and_result(self):
        job = {"id": "abc", "operation": "read"}
        stop = Mock()
        stop.is_set.return_value = stop.wait.return_value = False
        call = Mock(
            side_effect=[
                dict(job, state="queued"),
                dict(job, state="succeeded"),
                {"data": []},
            ]
        )
        self.assertEqual(read_job(call, {}, stop, 60), {"data": []})
        self.assertEqual(
            [c.args[0] for c in call.call_args_list], ["", "/abc", "/abc/result"]
        )

    def test_timeout_cancels_only_owned_job_and_never_resubmits(self):
        job = {"id": "abc", "operation": "read", "state": "running"}
        stop = Mock()
        stop.is_set.return_value = stop.wait.return_value = False
        call = Mock(side_effect=[job, TimeoutError(), dict(job, state="cancelled")])
        with self.assertRaises(TimeoutError):
            read_job(call, {}, stop, 60)
        self.assertEqual(
            [c.args[0] for c in call.call_args_list], ["", "/abc", "/abc/cancel"]
        )
        call = Mock(side_effect=TimeoutError())
        with self.assertRaises(TimeoutError):
            read_job(call, {}, stop, 60)
        self.assertEqual(call.call_count, 1)

    def test_untrusted_id_and_endpoint(self):
        call = Mock(return_value={"id": "../wrong"})
        with self.assertRaises(ValueError):
            read_job(call, {}, threading.Event(), 60)
        self.assertEqual(call.call_count, 1)
        for url in (
            "http://host/read/jobs",
            "https://token@host/read/jobs",
            "https://host/read",
        ):
            with self.assertRaises(ValueError):
                transport(url, None)

    def test_wrong_operation_is_never_cancelled(self):
        call = Mock(
            return_value={"id": "abc", "operation": "extract", "state": "running"}
        )
        with self.assertRaises(ValueError):
            read_job(call, {}, threading.Event(), 60)
        self.assertEqual(call.call_count, 1)

    def test_content_failure_is_a_page_finding(self):
        import read_ocr_jobs as jobs

        call = Mock(
            return_value={
                "id": "abc",
                "operation": "read",
                "state": "failed",
                "error": "ReadOutputTruncated",
            }
        )
        result = jobs.read_page(call, "model", 8192, b"page", 60, threading.Event())
        self.assertEqual(result["findings"][0]["reason"], "ReadOutputTruncated")
        self.assertEqual(call.call_count, 1)

    def test_region_plan(self):
        import hashlib
        import io

        from read_ocr_jobs import regions

        try:
            from PIL import Image
        except ImportError:
            self.skipTest("Pillow required for region plans")
        buf = io.BytesIO()
        page = Image.new("RGB", (4, 4))
        page.putpixel((1, 1), (255, 0, 0))
        page.save(buf, format="PNG")
        data = buf.getvalue()
        box = [1, 1, 4, 3, 90]
        plan = {"sha256": hashlib.sha256(data).hexdigest(), "regions": [box]}
        (png,) = regions(data, plan)
        with Image.open(io.BytesIO(png)) as crop:
            self.assertEqual(crop.size, (2, 3))
            self.assertEqual(crop.getpixel((1, 0)), (255, 0, 0))
        for invalid in (
            dict(plan, sha256="bad"),
            dict(plan, regions=[box] * 9),
            dict(plan, regions=[box, [0, 0, 5, 5, 0]]),
        ):
            with self.assertRaises(ValueError):
                next(regions(data, invalid))

    def test_local_selector_uses_pinned_backend_name(self):
        from read_ocr_jobs import read_page

        model = "org/reader@" + "a" * 40
        job = {"id": "abc", "operation": "read", "state": "succeeded"}
        import hashlib

        source = {
            "id": "image-0",
            "page_count": 1,
            "sha256": hashlib.sha256(b"page").hexdigest(),
        }
        response = {
            "model": model,
            "document": {"status": "complete", "sources": [source]},
            "data": [
                {
                    "status": "complete",
                    "text": "Hello",
                    "source_id": "image-0",
                    "number": 1,
                }
            ],
        }
        call = Mock(
            side_effect=[job, response, job, dict(response, model=model[:-1] + "b")]
        )
        self.assertEqual(
            read_page(call, "local/" + model, 8192, b"page", 60, threading.Event())[
                "findings"
            ],
            [],
        )
        with self.assertRaises(ValueError):
            read_page(call, "local/" + model, 8192, b"page", 60, threading.Event())

        call = Mock(side_effect=[job, response])
        with self.assertRaisesRegex(ValueError, "submitted page"):
            read_page(call, model, 8192, b"other", 60, threading.Event())
        response["document"]["status"] = "unresolved"
        call = Mock(side_effect=[job, response])
        result = read_page(call, model, 8192, b"page", 60, threading.Event())
        self.assertTrue(result["findings"])

    def test_unconfirmed_sibling_cancel_is_visible(self):
        from read_ocr_jobs import CancellationUnconfirmed

        started = threading.Event()

        def process(index, page, stop):
            if index == 0:
                self.assertTrue(started.wait(5))
                raise TimeoutError()
            started.set()
            self.assertTrue(stop.wait(5))
            raise CancellationUnconfirmed("check job abc")

        with self.assertRaisesRegex(CancellationUnconfirmed, "abc"):
            run_window(["a", "b"], 2, process)
