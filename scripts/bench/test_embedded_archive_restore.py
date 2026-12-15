#!/usr/bin/env python3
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

import pytest

from embedded_archive_restore import parse_profile


def profile():
    events = [
        ("prepare_generation", None),
        ("stage_primary", 4096),
        ("open_generation", None),
        ("activate_image", None),
        ("runUntilIdle", None),
        ("open_generation", None),
        ("activate_image", None),
        ("runUntilIdle", None),
        ("populate_generation", None),
        ("close_generation", 8192),
        ("publish_generation", None),
    ]
    return "\n".join(
        f"antfly_lite_restore phase={name} ns={n} rss_bytes=4 peak_rss_bytes=9 file_bytes={size or 'null'}"
        for n, (name, size) in enumerate(events)
    )


def test_profile_preserves_retries_and_forwards_unrelated_diagnostics(capsys):
    events = parse_profile("worker retry\n" + profile())
    assert capsys.readouterr().err == "worker retry\n"
    assert [event["ns"] for event in events if event["phase"] == "runUntilIdle"] == [
        4,
        7,
    ]
    assert events[1]["file_bytes"] == 4096
    assert events[-2]["file_bytes"] == 8192
    assert events[-1] == {
        "phase": "publish_generation",
        "ns": 10,
        "rss_bytes": 4,
        "peak_rss_bytes": 9,
    }


@pytest.mark.parametrize(
    "stderr",
    [
        "",
        profile().rsplit("\n", 1)[0],
        profile().replace("runUntilIdle", "unknown"),
        profile().replace("file_bytes=4096", "file_bytes=null"),
        profile().replace("rss_bytes=4", "rss_bytes=-1"),
    ],
)
def test_profile_rejects_missing_or_invalid_evidence(stderr):
    with pytest.raises(ValueError):
        parse_profile(stderr)
