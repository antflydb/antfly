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
import subprocess

import pytest

from recovery.kind import rotation_evidence, rotation_script


def report(gen):
    ref = f"3-wal-{gen}"
    return dict(
        format="directory_key",
        store_id="ab" * 16,
        sha256=str(gen) * 64,
        index_format="graph",
        required_wal_cipher="aes256-gcm",
        envelope_cipher="xchacha20-poly1305",
        wrapping_key_id=ref,
        key_dependency=dict(
            version=1,
            role="directory",
            scope="antfly/directory-primary-key/v1",
            member="journal",
            revision=1,
            key_reference=ref,
            key_version=None,
            cipher="xchacha20-poly1305",
            recovery="cold_reopen_and_read",
        ),
    )


def check(*reports):
    return rotation_evidence(
        "progress\n" + "\n".join(map(json.dumps, reports)),
        3,
        [("wal", "wal", "journal")],
    )


def test_rotation_matches_owner_and_store():
    [item] = check(report(1), report(2))
    assert item["key_dependency"]["member"] == "journal"
    assert item["wrapping_key_id"] == "3-wal-2"
    assert item["old_key_rejected"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("store_id", "ef" * 16),
        ("index_format", "primary"),
        ("required_wal_cipher", None),
        ("sha256", "1" * 64),
        ("wrapping_key_id", "3-wal-1"),
        ("format", "root"),
    ],
)
def test_reject_changed_enrollment(field, value):
    with pytest.raises(ValueError):
        check(report(1), {**report(2), field: value})


def test_reject_unbound_replacement():
    new = report(2)
    new["key_dependency"]["member"] = "unrelated"
    with pytest.raises(ValueError):
        check(report(1), new)
    del new["key_dependency"]
    with pytest.raises(ValueError):
        check(report(1), new)
    with pytest.raises(ValueError):
        check(report(2))


@pytest.mark.parametrize(
    "code,message,accepted",
    [
        (1, "(error.Unavailable)", True),
        (1, "(error.FileNotFound)", False),
        (1, "", False),
        (0, "(error.Unavailable)", False),
        (137, "(error.Unavailable)", False),
    ],
)
def test_rotation_requires_expected_rejection(tmp_path, code, message, accepted):
    key = tmp_path / "old"
    key.write_text("fixture")
    cli = tmp_path / "cli"
    cli.write_text(
        """#!/bin/sh
if test "$2" = rewrap-directory-primary; then
    touch rotated
elif test -f rotated && test "$5" = "$OLD"; then
    echo "$MESSAGE" >&2
    exit "$CODE"
fi
"""
    )
    cli.chmod(0o700)
    script = rotation_script(
        str(cli), [("wal", "directory", "journal")], require_marker=False
    ).replace("/old/wal", str(key))
    result = subprocess.run(
        ["sh", "-c", script],
        cwd=tmp_path,
        env={"CODE": str(code), "MESSAGE": message, "OLD": str(key)},
        check=False,
    )
    assert (result.returncode == 0) == accepted
