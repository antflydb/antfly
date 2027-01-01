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

"""Count the callers of shared file writers in the storage review inventory."""

import tempfile
import unittest
from pathlib import Path

from check_zig_checksum_usage import tokens
from test_zig_scratch_policy import FILE_ACQUISITION, ROOT, storage_io_sites


class StorageIOAdapters(unittest.TestCase):
    def test_exported_destination_writers_require_caller_review(self):
        # A new overload can add a destination without introducing any new
        # low-level I/O. Follow the exported API, including server re-exports.
        server = ROOT / "antfly/src"
        embedded = ROOT / "antfly-embedded/src"
        provider = ROOT.parent / "lib/objectstore/src"
        backup = (
            "copyFile",
            "copyDirectory",
            "copyNativeDirectory",
            "writeFile",
            "downloadDirectory",
        )
        for path, prefixes in (
            (server / "api/backups.zig", backup),
            (embedded / "api/backups.zig", backup),
            (
                embedded / "storage/db/native_backup.zig",
                ("copyFile", "writeFile", "reopenStaging"),
            ),
            (server / "api/native_query_link_gc.zig", "replaceFile"),
            (server / "api/restore_materialization.zig", "writeAtomic"),
            (server / "common/migration_files.zig", "writeAtomic"),
            (embedded / "capi/db.zig", "capiRenameFile"),
            (provider / "transfer.zig", ("create", "stage", "publish")),
            (provider / "client.zig", ("getFile", "getPrefix")),
        ):
            with self.subTest(module=path.relative_to(ROOT.parent)):
                values = [t.value for t in tokens(path.read_text())]
                exported = {
                    name
                    for visibility, kind, name in zip(values, values[1:], values[2:])
                    if visibility == "pub"
                    and kind in {"fn", "const"}
                    and name.startswith(prefixes)
                }
                self.assertTrue(exported)
                self.assertEqual(exported - FILE_ACQUISITION, set())

    def test_standby_and_provider_calls_keep_their_source_owners(self):
        # Standby helpers have common names. Match them through their module
        # without treating unrelated operations, such as a memory copy, as I/O.
        standby = "antfly/src/storage/hot_standby/seed_artifact.zig"
        worker = "lib/objectstore/src/client.zig"
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            seed = root / "pkg" / standby
            seed.parent.mkdir(parents=True)
            seed.write_text(
                """
                const files: type = @import("seed_files.zig");
                const local = files;
                fn install() !void {
                    const pending = try local.atomic(io, dest, .replace);
                    try @field(local, "copy")(io, from, to);
                    try @import("seed_files.zig").copy(io, from, replica);
                    memory.copy(from, to);
                }
                test "fixture" { _ = try local.atomic(io, path, .create); }
                """
            )
            client = root / worker
            client.parent.mkdir(parents=True)
            client.write_text(
                """
                const stage = transfer.stageDownload;
                fn download() !void {
                    var output = try stage(io, path, cancellation);
                    try transfer.publishDownload(&output, io, cancellation);
                }
                """
            )
            self.assertCountEqual(
                storage_io_sites(root / "pkg"),
                [
                    (standby, "install", "seed_files.atomic"),
                    (standby, "install", "seed_files.copy"),
                    (standby, "install", "seed_files.copy"),
                    (worker, None, "stageDownload"),
                    (worker, "download", "publishDownload"),
                ],
            )
