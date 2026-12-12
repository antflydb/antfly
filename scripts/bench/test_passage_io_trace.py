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

import unittest

from passage_io_trace import reconcile

LOG = """passage_io_interval counter_start_ns=1 release_ns=2 last_response_ns=3 counter_end_ns=4 warm=false
passage_page_io reads=2 bytes=8192 warm=false
passage_page_io reads=0 bytes=0 warm=true
1 passed; 0 skipped; 0 failed; 0 leaked.
"""


class TraceAccounting(unittest.TestCase):
    def setUp(self):
        self.r = dict(
            serving_reads=2,
            serving_bytes=8192,
            begin_ns=1,
            end_ns=4,
            errors={},
            extents=1,
            events=dict(
                block_bio_queue=dict(primary=2), block_rq_issue=dict(primary=1)
            ),
            bytes_by_file_class=dict(
                block_bio_queue=dict(primary=8192), block_rq_issue=dict(primary=8192)
            ),
        )

    def test_layers_are_separate(self):
        report = reconcile(LOG, self.r)
        self.assertTrue(report["reconciled"])
        self.assertEqual(report["layers"]["block_rq_issue"]["reads_minus_cgroup"], -1)

    def test_reject_wrong_wave_or_partial_inventory(self):
        with self.assertRaises(ValueError):
            reconcile(LOG, dict(self.r, begin_ns=2))
        with self.assertRaises(ValueError):
            reconcile(LOG, dict(self.r, errors={"missing": 1}))
        with self.assertRaises(ValueError):
            reconcile(LOG.replace("1 passed", "0 passed"), self.r)

    def test_expose_missed_bytes_and_unknown_extents(self):
        self.r["bytes_by_file_class"]["block_rq_issue"]["primary"] = 4096
        self.assertFalse(reconcile(LOG, self.r)["reconciled"])
        self.r["bytes_by_file_class"]["block_rq_issue"] = {
            "unmapped_or_cross_extent": 8192
        }
        self.r["events"]["block_rq_issue"] = {"unmapped_or_cross_extent": 1}
        self.assertFalse(reconcile(LOG, self.r)["reconciled"])
