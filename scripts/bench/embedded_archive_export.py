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

"""Compare file exports from encrypted Lite. Creates synthetic plaintext on disk."""

import argparse
import json
import multiprocessing
import os
import statistics
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from directory_primary_encryption import write_keyring
from embedded_archive_restore import (
    DEFAULT_TEXT_INDEX,
    _digest,
    document,
    peak_rss_bytes,
    seed_table,
)

VERSIONS = {"aes256-gcm": 2, "xchacha20-poly1305": 1}
MODES = ("stream", "buffered", *VERSIONS)


def isolated(fn, *args):
    # A new interpreter per operation resets native state and process high water.
    with ProcessPoolExecutor(
        1, mp_context=multiprocessing.get_context("spawn")
    ) as pool:
        return pool.submit(fn, *args).result()


def seed(root, rows, size):
    import antfly_embedded as af

    for purpose in ("source", "archive", "destination"):
        write_keyring(root / purpose, purpose)
    with af.create(root / "source.aflite", file_keyring=root / "source") as db:
        db.delete_index(DEFAULT_TEXT_INDEX)
        entries = ((str(i), document(i, size)) for i in range(rows))
        seed_table(db, entries, size, indexed=False)


def measure(root, archive, mode, operation):
    if mode in VERSIONS:
        os.environ["ANTFLY_BACKUP_WRITE_CIPHER"] = mode
    import antfly_embedded as af
    from antfly_embedded import _ffi
    from antfly_embedded._database import _write_file_atomically

    lib = _ffi.get_lib()
    if not os.path.samefile(lib._name, os.environ["ANTFLY_LIBRARY"]):
        raise ValueError("unexpected native library")
    if not hasattr(lib, "antfly_db_backup_file"):
        raise ValueError("native streaming export unavailable")
    key = root / "archive" if mode in VERSIONS else None
    target = archive.parent / "restored.aflite"
    started = time.monotonic()
    if operation == "export":
        with af.open_readonly(
            root / "source.aflite", file_keyring=root / "source"
        ) as db:
            if mode == "buffered":
                # Exercise the previous SDK fallback without an extra Python copy.
                with db._backup_view(None) as view:
                    _write_file_atomically(str(archive), view)
            else:
                db.backup_to_file(archive, keyring=key)
    elif key:
        with af.create(target, file_keyring=root / "destination") as db:
            db.import_encrypted_file(archive, keyring=key)
    else:
        af.restore_file(target, archive)
    elapsed = time.monotonic() - started
    return {
        "seconds": elapsed,
        "peak_rss_bytes": peak_rss_bytes(),
        "archive_bytes_per_second": archive.stat().st_size / elapsed,
    }


def verify(root, directory, encrypted, rows, size):
    import antfly_embedded as af

    key = root / "destination" if encrypted else None
    with af.open_readonly(directory / "restored.aflite", file_keyring=key) as db:
        for i in range(rows):
            if db.lookup(str(i)) != document(i, size):
                raise ValueError(f"recovered row {i} differs")
        if not db.check()["valid"]:
            raise ValueError("recovered Lite file failed integrity checks")


def check_archive(path, mode, expected):
    if mode in VERSIONS:
        with path.open("rb") as stream:
            if stream.read(10) != b"ANTFLYE\n" + VERSIONS[mode].to_bytes(2, "little"):
                raise ValueError(f"unexpected {mode} header")
        return expected
    actual = _digest(path)
    if expected is not None and actual != expected:
        raise ValueError("streamed and buffered archives differ")
    return actual


def compare(root, rows, size, rounds):
    library = Path(os.environ["ANTFLY_LIBRARY"])
    digest = _digest(library)
    isolated(seed, root, rows, size)
    samples = []
    expected = None
    for trial in range(rounds):
        for mode in MODES if trial % 2 == 0 else reversed(MODES):
            with tempfile.TemporaryDirectory(dir=root) as tmp:
                directory = Path(tmp)
                archive = directory / (
                    "backup.afe" if mode in VERSIONS else "backup.afb"
                )
                export = isolated(measure, root, archive, mode, "export")
                expected = check_archive(archive, mode, expected)
                restore = isolated(measure, root, archive, mode, "restore")
                restore["destination_bytes"] = (
                    (directory / "restored.aflite").stat().st_size
                )
                length = archive.stat().st_size
                archive.unlink()
                isolated(verify, root, directory, mode in VERSIONS, rows, size)
                samples.append(
                    dict(
                        mode=mode, archive_bytes=length, export=export, restore=restore
                    )
                )
    if digest != _digest(library):
        raise ValueError("library changed during measurement")
    medians = {}
    for mode in MODES:
        group = [s for s in samples if s["mode"] == mode]
        medians[mode] = {
            op: {k: statistics.median(s[op][k] for s in group) for k in group[0][op]}
            for op in ("export", "restore")
        }
    return dict(
        library_sha256=digest,
        afb_sha256=expected,
        rows=rows,
        hex_payload_bytes_per_row=size * 2,
        medians=medians,
        samples=samples,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--work-dir", type=Path, required=True, help="protected local volume"
    )
    parser.add_argument("--rows", type=int, default=128)
    parser.add_argument(
        "--value-bytes", type=int, default=524288, help="before hex encoding"
    )
    parser.add_argument("--rounds", type=int, default=2)
    args = parser.parse_args()
    if min(args.rows, args.value_bytes, args.rounds) < 1:
        parser.error("rows, value bytes and rounds must be positive")
    with tempfile.TemporaryDirectory(dir=args.work_dir.resolve()) as tmp:
        print(json.dumps(compare(Path(tmp), args.rows, args.value_bytes, args.rounds)))


if __name__ == "__main__":
    main()
