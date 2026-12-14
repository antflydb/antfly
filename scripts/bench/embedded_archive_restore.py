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
import multiprocessing
import random
import resource
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

import antfly_embedded as af
from directory_primary_encryption import write_keyring


def document(index, size):
    return {"payload": random.Random(index).randbytes(size).hex()}


def peak_rss_bytes():
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return peak if sys.platform == "darwin" else peak * 1024


def measure_export(source, source_key, archive, archive_key):
    started = time.monotonic()
    with af.open_readonly(source, file_keyring=source_key) as db:
        db.backup_to_file(archive, keyring=archive_key)
    elapsed = time.monotonic() - started
    peak = peak_rss_bytes()
    return {
        "archive_bytes": archive.stat().st_size,
        "export_seconds": elapsed,
        "peak_rss_bytes": peak,
    }


def prepare(root, rows, size, *, encrypted_source=False, without_text=False):
    root.mkdir(mode=0o700, parents=True)
    info = {"rows": rows, "value_bytes": size, "without_text": without_text}
    archive_key = write_keyring(root / "archive-key.json", "archive")
    write_keyring(root / "restore-key.json", "destination")
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        source = Path(tmp) / "source.aflite"
        source_key = (
            write_keyring(Path(tmp) / "source.json", "source")
            if encrypted_source
            else None
        )
        with af.create(source, file_keyring=source_key) as db:
            db.create_table("named", {})
            with db.open_table("named") as named:
                for parity, table in enumerate((db, named)):
                    if without_text and not table.delete_index("full_text_index_v0"):
                        raise ValueError(
                            "expected the default text index on both tables"
                        )
                    for start in range(parity, rows, 64):
                        table.batch_json(
                            {
                                "inserts": {
                                    str(i): document(i, size)
                                    for i in range(start, min(rows, start + 64), 2)
                                }
                            }
                        )
            if not encrypted_source:
                db.backup_to_file(root / "backup.afe", keyring=archive_key)
        if encrypted_source:
            # Start fresh after closing the writer. The export high-water
            # mark excludes seeding, and restore never gets the source key.
            with ProcessPoolExecutor(
                max_workers=1, mp_context=multiprocessing.get_context("spawn")
            ) as pool:
                cost = pool.submit(
                    measure_export, source, source_key, root / "backup.afe", archive_key
                ).result()
            print(json.dumps({**info, **cost}))
    (root / "fixture.json").write_text(json.dumps(info))


def restore(root):
    info = json.loads((root / "fixture.json").read_text())
    archive = root / "backup.afe"
    recovery = root / "restore-key.json"
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        path = Path(tmp) / "target.aflite"
        start = time.monotonic()
        with af.create(path, file_keyring=recovery) as db:
            ready = time.monotonic()
            db.import_encrypted_file(
                archive, keyring=root / "archive-key.json", staging_dir=tmp
            )
            imported = time.monotonic()
            import_peak = peak_rss_bytes()
        closed = time.monotonic()
        peak = peak_rss_bytes()
        with (
            af.open_readonly(path, file_keyring=recovery) as db,
            db.open_table("named") as named,
        ):
            if "without_text" in info:
                for parity, table in enumerate((db, named)):
                    indexes = table.status()["stats"]["indexes"]
                    text = [
                        index
                        for index in indexes
                        if index["name"] == "full_text_index_v0"
                    ]
                    expected = (
                        []
                        if info["without_text"]
                        else [(info["rows"] + 1 - parity) // 2]
                    )
                    if [index["doc_count"] for index in text] != expected:
                        raise ValueError(f"unexpected restored text index: {text}")
            for i in range(info["rows"]):
                table = named if i % 2 else db
                if table.lookup(str(i)) != document(i, info["value_bytes"]):
                    raise ValueError(f"restore mismatch at row {i}")
        print(
            json.dumps(
                {
                    **info,
                    "archive_bytes": archive.stat().st_size,
                    "restore_seconds": closed - start,
                    "create_seconds": ready - start,
                    "import_seconds": imported - ready,
                    "close_seconds": closed - imported,
                    "peak_through_import_bytes": import_peak,
                    "restored_file_bytes": path.stat().st_size,
                    "peak_rss_bytes": peak,
                }
            )
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    create = commands.add_parser("prepare", help="create a new fixture directory")
    create.add_argument("directory", type=Path)
    create.add_argument(
        "--encrypted-source",
        action="store_true",
        help="seed with a temporary file key and measure export in a new process",
    )
    create.add_argument(
        "--without-text",
        action="store_true",
        help="drop both default text indexes before seeding to isolate primary restore cost",
    )
    create.add_argument("--rows", type=int, default=512)
    create.add_argument("--value-bytes", type=int, default=32768)
    commands.add_parser("restore", help="measure one restore").add_argument(
        "directory", type=Path
    )
    args = parser.parse_args()
    if args.command == "prepare":
        if args.rows < 2 or args.value_bytes < 1:
            parser.error("prepare requires at least two rows and one byte per value")
        prepare(
            args.directory,
            args.rows,
            args.value_bytes,
            encrypted_source=args.encrypted_source,
            without_text=args.without_text,
        )
    else:
        restore(args.directory)


if __name__ == "__main__":
    main()
