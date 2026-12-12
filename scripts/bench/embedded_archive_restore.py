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

"""Prepare a reproducible two-table AFE, or time one verified cold SDK restore."""

import argparse
import json
import random
import resource
import sys
import tempfile
import time
from pathlib import Path

import antfly_embedded as af
from directory_primary_encryption import write_keyring


def document(index, size):
    return {"payload": random.Random(index).randbytes(size).hex()}


def prepare(root, rows, size):
    root.mkdir(mode=0o700, parents=True)
    archive_key = write_keyring(root / "archive-key.json", "archive")
    write_keyring(root / "restore-key.json", "destination")
    with (
        tempfile.TemporaryDirectory(dir=root) as tmp,
        af.create(Path(tmp) / "source.aflite") as db,
    ):
        db.create_table("named", {})
        with db.open_table("named") as named:
            for parity, table in enumerate((db, named)):
                for start in range(parity, rows, 64):
                    table.batch_json(
                        {
                            "inserts": {
                                str(i): document(i, size)
                                for i in range(start, min(rows, start + 64), 2)
                            }
                        }
                    )
        db.backup_to_file(root / "backup.afe", keyring=archive_key)
    (root / "fixture.json").write_text(json.dumps({"rows": rows, "value_bytes": size}))


def restore(root):
    info = json.loads((root / "fixture.json").read_text())
    archive = root / "backup.afe"
    recovery = root / "restore-key.json"
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        path = Path(tmp) / "target.aflite"
        start = time.monotonic()
        with af.create(path, file_keyring=recovery) as db:
            db.import_encrypted_file(
                archive, keyring=root / "archive-key.json", staging_dir=tmp
            )
        elapsed = time.monotonic() - start
        peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        with (
            af.open_readonly(path, file_keyring=recovery) as db,
            db.open_table("named") as named,
        ):
            for i in range(info["rows"]):
                table = named if i % 2 else db
                if table.lookup(str(i)) != document(i, info["value_bytes"]):
                    raise ValueError(f"restore mismatch at row {i}")
        print(
            json.dumps(
                {
                    **info,
                    "archive_bytes": archive.stat().st_size,
                    "restore_seconds": elapsed,
                    "peak_rss_bytes": peak if sys.platform == "darwin" else peak * 1024,
                }
            )
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("prepare", help="create a new fixture directory")
    create.add_argument("directory", type=Path)
    create.add_argument("--rows", type=int, default=512)
    create.add_argument("--value-bytes", type=int, default=32768)
    commands.add_parser("restore", help="measure one restore").add_argument(
        "directory", type=Path
    )
    args = parser.parse_args()
    if args.command == "prepare":
        if args.rows < 2 or args.value_bytes < 1:
            parser.error("prepare requires at least two rows and one byte per value")
        prepare(args.directory, args.rows, args.value_bytes)
    else:
        restore(args.directory)


if __name__ == "__main__":
    main()
