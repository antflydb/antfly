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

"""Decode only Antfly execution records from bounded lines."""

import json
import re

LINE_LIMIT = 16384
_TEXT = re.compile(rb"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ warn  \[execution\] ")


def decode(line):
    if len(line) > LINE_LIMIT:
        return None
    line = _TEXT.sub(b"", line.removeprefix(b"warning(execution): "), count=1)
    try:
        if line.startswith(b'{"ts":'):
            outer = json.loads(line)
            if outer.get("scope") != "execution" or outer.get("level") != "warn":
                return None
            msg = outer.get("msg")
            if not isinstance(msg, str):
                return None
            line = msg.encode()
        if line.startswith(b'{"event":'):
            return json.loads(line)
    except (ValueError, RecursionError):
        return None
    return None
