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
from types import SimpleNamespace
import pytest
from recovery import drills


@pytest.mark.parametrize("changed", ["authority", "options", "file", "field"])
def test_provider_acquisition_cannot_switch_managed_authority(
    tmp_path, monkeypatch, changed
):
    for name in ("archive", "directory", "authority", "file", "field"):
        (tmp_path / name).write_bytes(b"fixture")
    config = tmp_path / "options"
    config.write_text(json.dumps(dict(file_keyring="file", field_keyring="field")))
    args = SimpleNamespace(
        archive_size=1,
        timeout_seconds=5,
        archive_sha256="01" * 32,
        archive_keyring=tmp_path / "archive",
        directory_keyring=tmp_path / "directory",
        managed_options=config,
        managed_operator_secret=tmp_path / "authority",
        checks="checks",
    )
    monkeypatch.setattr(drills, "load_managed_recovery_checks", lambda *args: ())
    recovery = drills.ArchiveRecovery(args, managed=True)
    replacement = tmp_path / "replacement"
    replacement.write_bytes((tmp_path / changed).read_bytes())
    replacement.replace(tmp_path / changed)

    def unexpected(*args):
        pytest.fail("restore started after authority changed")

    monkeypatch.setattr(drills, "restore_managed_archive", unexpected)
    with pytest.raises(drills.VerificationError, match="during archive acquisition"):
        recovery.restore(tmp_path / "archive", unexpected)


def test_managed_directory_requires_separate_root_audit(tmp_path):
    import hashlib
    from recovery.managed import _verified_generation

    key = tmp_path / "directory.key"
    key.write_bytes(b"first")
    with pytest.raises(ValueError, match="missing managed root"):
        _verified_generation(tmp_path, {})
    approved = {key: hashlib.sha256(b"first").hexdigest()}
    assert _verified_generation(tmp_path, approved).files == 1
    key.write_bytes(b"second")
    with pytest.raises(ValueError, match="changed managed root"):
        _verified_generation(tmp_path, approved)
