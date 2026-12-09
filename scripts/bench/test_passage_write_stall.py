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
from concurrent.futures import Future

from passage_write_stall import await_ack


class OutstandingWriteTest(unittest.TestCase):
    def test_reports_while_write_is_pending(self):
        future = Future()
        observations = []

        def observe():
            observations.append(future.done())
            future.set_result("ack")

        self.assertEqual(await_ack(future, observe, interval=0), "ack")
        self.assertEqual(observations, [False])

    def test_propagates_request_timeout(self):
        future = Future()
        future.set_exception(TimeoutError("client timeout"))
        with self.assertRaisesRegex(TimeoutError, "client timeout"):
            await_ack(future, self.fail, interval=0)
