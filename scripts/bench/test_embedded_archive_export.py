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

import os

import pytest

from embedded_archive_export import MODES, check_archive, compare


def test_refuse_divergent_exports(tmp_path):
    archive = tmp_path / "test.afb"
    archive.write_bytes(b"one")
    expected = check_archive(archive, "buffered", None)
    archive.write_bytes(b"two")
    with pytest.raises(ValueError, match="archives differ"):
        check_archive(archive, "stream", expected)


@pytest.mark.parametrize(
    "header", [b"ANTFLYE\n\x02", b"ANTFLYE\n\x01\0", b"ANTFLYB\n\x02\0"]
)
def test_refuse_wrong_cipher_or_truncated_header(tmp_path, header):
    archive = tmp_path / "test.afe"
    archive.write_bytes(header)
    with pytest.raises(ValueError, match="unexpected"):
        check_archive(archive, "aes256-gcm", None)


@pytest.mark.skipif(not os.getenv("ANTFLY_LIBRARY"), reason="requires embedded library")
def test_native_round_trip(tmp_path):
    report = compare(tmp_path, 3, 1024, 2)
    assert [s["mode"] for s in report["samples"]] == [*MODES, *reversed(MODES)]
    assert len(report["afb_sha256"]) == 64
    for mode in MODES:
        assert report["medians"][mode]["restore"]["destination_bytes"] > 0
        for operation in ("export", "restore"):
            metrics = report["medians"][mode][operation]
            assert metrics["peak_rss_bytes"] > 0
            assert metrics["archive_bytes_per_second"] > 0
            assert metrics["seconds"] > 0
