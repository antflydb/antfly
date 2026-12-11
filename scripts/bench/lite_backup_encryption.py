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

"""Measure Lite archive export/restore or native snapshot key rotation on one synthetic database."""

import argparse
import base64
import hashlib
import json
import os
import random
import secrets
import statistics
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def measure(command, *, stdout=subprocess.DEVNULL):
    # wait4 gives this child's peak RSS, independent of earlier, larger jobs.
    start = time.monotonic()
    with subprocess.Popen(command, stdout=stdout) as process:
        _, status, usage = os.wait4(process.pid, 0)
        process.returncode = os.waitstatus_to_exitcode(status)
        if process.returncode:
            raise subprocess.CalledProcessError(process.returncode, command)
    return {
        "seconds": time.monotonic() - start,
        "cpu_seconds": usage.ru_utime + usage.ru_stime,
        "peak_rss_bytes": usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024),
    }


def benchmark(args, root):
    lite = [str(args.binary.resolve()), "lite"]
    source = root / "source.aflite"
    key = root / "key.json"
    cipher_flags = ["--cipher", args.cipher] if args.cipher else []
    file_cipher_flags = cipher_flags if args.rotation or args.encrypted_files else []

    def keyring(path, name):
        entry = {"id": name, "key": secrets.token_hex(32)}
        if args.cipher:
            entry["cipher"] = args.cipher
        with path.open("x") as stream:
            json.dump({"active": name, "keys": [entry]}, stream)

    keyring(key, "archive")
    source_credentials = []
    destination_credentials = []
    if args.rotation or args.encrypted_files:
        source_key = root / "source-key.json"
        keyring(source_key, "source")
        source_credentials = ["--file-keyring", str(source_key)]
    if args.encrypted_files and not args.rotation:
        destination_key = root / "destination-key.json"
        keyring(destination_key, "destination")
        destination_credentials = ["--file-keyring", str(destination_key)]
    rng = random.Random(1977)
    probes = {0, args.rows // 2, args.rows - 1}
    expected = {}
    expected_hashes = {}
    subprocess.run(
        [*lite, *source_credentials, "init", source, *file_cipher_flags],
        check=True,
        stdout=subprocess.DEVNULL,
    )
    batch = root / "batch.json"
    for start in range(0, args.rows, 64):
        rows = {}
        for index in range(start, min(start + 64, args.rows)):
            value = base64.b64encode(rng.randbytes(args.value_bytes)).decode()
            rows[str(index)] = {"payload": value}
            if index in probes:
                expected[index] = value
            if args.verify_all:
                expected_hashes[str(index)] = hashlib.sha256(value.encode()).digest()
        batch.write_text(json.dumps({"inserts": rows}))
        subprocess.run(
            [*lite, *source_credentials, "batch", source, "--file", batch],
            check=True,
            stdout=subprocess.DEVNULL,
        )
    subprocess.run(
        [*lite, *source_credentials, "run-until-idle", source],
        check=True,
        stdout=subprocess.DEVNULL,
    )

    def lookup(database, index, file_credentials):
        return json.loads(
            subprocess.check_output(
                [
                    *lite,
                    *file_credentials,
                    "lookup",
                    database,
                    "--key",
                    str(index),
                    "--readonly",
                ]
            )
        )

    def verify_all_rows(database, file_credentials, *, cli=lite):
        outstanding = expected_hashes.copy()
        scan_file = root / "verify-scan.json"
        start = ""
        # Each scan opens the file in a new process. Keep the decoded response
        # bounded while amortizing that work over more small documents.
        estimated_row_bytes = 4 * ((args.value_bytes + 2) // 3) + 128
        page_size = max(1, min(512, (4 * 1024 * 1024) // estimated_row_bytes))
        while True:
            scan_file.write_text(
                json.dumps(
                    {
                        "from": start,
                        "fields": ["payload"],
                        "include_documents": True,
                        "limit": page_size,
                    }
                )
            )
            page = json.loads(
                subprocess.check_output(
                    [*cli, *file_credentials, "scan", database, "--file", scan_file]
                )
            )["documents"]
            for row in page:
                key = row["_id"]
                digest = hashlib.sha256(row["_source"]["payload"].encode()).digest()
                if key <= start or outstanding.pop(key, None) != digest:
                    raise ValueError(
                        f"document {key} differs from the generated fixture"
                    )
                start = key
            if len(page) < page_size:
                break
        if outstanding:
            raise ValueError(f"restored database omitted {len(outstanding)} documents")

    def verify(database, file_credentials=()):
        if args.verify_all:
            verify_all_rows(database, file_credentials)
            return
        for index, payload in expected.items():
            doc = lookup(database, index, file_credentials)
            if (
                doc.get("found") is not True
                or doc.get("_id") != str(index)
                or doc.get("_source", {}).get("payload") != payload
            ):
                raise ValueError(f"document {index} differs from the generated fixture")

    def verify_destination_key(database, *, cli=lite):
        for credentials in ([], source_credentials):
            probe = subprocess.run(
                [*cli, *credentials, "lookup", database, "--key", "0", "--readonly"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            if probe.returncode == 0:
                raise ValueError(
                    "restored Lite file opened without its destination key"
                )

    verify(source, source_credentials)
    samples = []
    if args.restore_baseline:
        archive = root / "retained.afe"
        credentials = ["--keyring", key]
        subprocess.run(
            [
                *lite,
                *source_credentials,
                "backup",
                source,
                "--out",
                archive,
                *credentials,
                *cipher_flags,
            ],
            check=True,
            stdout=subprocess.DEVNULL,
        )

        def archive_digest():
            digest = hashlib.sha256()
            with archive.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            return digest.hexdigest()

        before = archive_digest()
        builds = (
            ("baseline", [str(args.restore_baseline.resolve()), "lite"]),
            ("candidate", lite),
        )
        for trial in range(args.repeats):
            order = builds if trial % 2 == 0 else reversed(builds)
            for build, cli in order:
                with tempfile.TemporaryDirectory(dir=root) as folder:
                    destination = Path(folder)
                    restored = destination / "restored.aflite"
                    scratch = destination / "unusable-scratch"
                    scratch.touch()
                    cost = measure(
                        [
                            *cli,
                            *destination_credentials,
                            "restore",
                            archive,
                            "--out",
                            restored,
                            "--staging-dir",
                            scratch,
                            *credentials,
                            *file_cipher_flags,
                        ]
                    )
                    verify_all_rows(restored, destination_credentials, cli=cli)
                    verify_destination_key(restored, cli=cli)
                    samples.append({"trial": trial + 1, "build": build, **cost})
        if archive_digest() != before:
            raise ValueError("restore changed the retained archive")
        return {
            "cipher": args.cipher,
            "rows": args.rows,
            "raw_value_bytes_per_row": args.value_bytes,
            "verified_values_per_output": args.rows,
            "archive_bytes": archive.stat().st_size,
            "archive_sha256": before,
            "samples": samples,
            "median_restore_seconds": {
                build: statistics.median(
                    sample["seconds"] for sample in samples if sample["build"] == build
                )
                for build, _ in builds
            },
        }

    if args.rotation:
        target_key = root / "next.json"
        keyring(target_key, "next")
        modes = ("snapshot", "rewrap", "rekey")
        for trial in range(args.repeats):
            start = trial % len(modes)
            for mode in modes[start:] + modes[:start]:
                with tempfile.TemporaryDirectory(dir=root) as folder:
                    output = Path(folder) / "copy.aflite"
                    rotation = (
                        ["--new-keyring", target_key] if mode != "snapshot" else []
                    )
                    cost = measure(
                        [
                            *lite,
                            *source_credentials,
                            mode,
                            source,
                            "--out",
                            output,
                            *rotation,
                        ]
                    )
                    verify(
                        output,
                        ["--file-keyring", target_key]
                        if rotation
                        else source_credentials,
                    )
                    samples.append(
                        {
                            "trial": trial + 1,
                            "mode": mode,
                            "output_bytes": output.stat().st_size,
                            **cost,
                        }
                    )
        return {
            "cipher": args.cipher,
            "rows": args.rows,
            "raw_value_bytes_per_row": args.value_bytes,
            "verified_values_per_output": args.rows if args.verify_all else len(probes),
            "source_bytes": source.stat().st_size,
            "samples": samples,
        }

    for trial in range(args.repeats):
        # Alternate order so that the same mode does not always warm the source.
        modes = ("afb", "afe") if trial % 2 == 0 else ("afe", "afb")
        for mode in modes:
            with tempfile.TemporaryDirectory(dir=root) as folder:
                destination = Path(folder)
                archive = destination / f"backup.{mode}"
                restored = destination / "restored.aflite"
                credentials = ["--keyring", str(key)] if mode == "afe" else []
                staging = destination
                if mode == "afe" and args.encrypted_files:
                    staging = destination / "unusable-scratch"
                    staging.touch()
                export = measure(
                    [
                        *lite,
                        *source_credentials,
                        "backup",
                        source,
                        "--out",
                        archive,
                        *credentials,
                        *(cipher_flags if credentials else []),
                    ]
                )
                archive_bytes = sum(
                    p.stat().st_size
                    for p in destination.glob("backup.*")
                    if p.is_file()
                )
                restore = measure(
                    [
                        *lite,
                        *destination_credentials,
                        "restore",
                        archive,
                        "--out",
                        restored,
                        "--staging-dir",
                        staging,
                        *credentials,
                        *file_cipher_flags,
                    ]
                )
                verify(restored, destination_credentials)
                if destination_credentials:
                    verify_destination_key(restored)
                sample = {
                    "trial": trial + 1,
                    "format": mode,
                    "archive_bytes": archive_bytes,
                    "export": export,
                    "restore": restore,
                }
                if args.inspect:
                    with tempfile.TemporaryFile(dir=destination) as report:
                        sample["inspect"] = measure(
                            [
                                str(args.binary.resolve()),
                                "backup",
                                "inspect",
                                "--input",
                                archive,
                                "--staging-dir",
                                staging,
                                *credentials,
                            ],
                            stdout=report,
                        )
                        report.seek(0)
                        inventory = json.load(report)
                    if (
                        not inventory["completeness"]["scan_complete"]
                        or inventory["inventory"]["documents"] != args.rows
                    ):
                        raise ValueError(f"Incomplete inventory for {archive}")
                samples.append(sample)
    ratios = {}
    operations = (
        ("export", "restore", "inspect") if args.inspect else ("export", "restore")
    )
    for operation in operations:
        times = {
            mode: statistics.median(
                row[operation]["seconds"] for row in samples if row["format"] == mode
            )
            for mode in ("afb", "afe")
        }
        ratios[operation] = times["afe"] / times["afb"]
    return {
        "cipher": args.cipher,
        "rows": args.rows,
        "raw_value_bytes_per_row": args.value_bytes,
        "encrypted_source_and_destination": args.encrypted_files,
        "verified_values_per_output": args.rows if args.verify_all else len(probes),
        "samples": samples,
        "median_encrypted_to_plain_time": ratios,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", required=True, type=Path)
    parser.add_argument(
        "--restore-baseline",
        type=Path,
        help="Compare this earlier CLI with --binary on the same encrypted archive",
    )
    parser.add_argument(
        "--work-dir",
        required=True,
        type=Path,
        help="Parent for a private temporary fixture on the target volume",
    )
    parser.add_argument(
        "--rotation",
        action="store_true",
        help="Compare encrypted snapshot, wrapping-key rotation and data-key rotation",
    )
    parser.add_argument(
        "--inspect",
        action="store_true",
        help="Also measure offline inspection and verify the full document count",
    )
    parser.add_argument(
        "--encrypted-files",
        action="store_true",
        help="Use independent file keys for the source and restored Lite files",
    )
    parser.add_argument(
        "--verify-all",
        action="store_true",
        help="Check every generated document value in bounded pages outside the timing",
    )
    parser.add_argument(
        "--cipher",
        choices=("aes256-gcm", "xchacha20-poly1305"),
        help="Set the archive, encrypted Lite file, and local key wrapper cipher",
    )
    parser.add_argument("--rows", type=int, default=512)
    parser.add_argument("--value-bytes", type=int, default=1024)
    parser.add_argument("--repeats", type=int, default=3)
    args = parser.parse_args()
    if args.rotation and args.inspect:
        parser.error("--inspect applies to portable archives")
    if args.restore_baseline:
        if args.rotation or args.inspect:
            parser.error("--restore-baseline measures restore only")
        args.encrypted_files = True
        args.verify_all = True
    if min(args.rows, args.value_bytes, args.repeats) < 1:
        parser.error("rows, value bytes and repeats must be positive")
    with tempfile.TemporaryDirectory(dir=args.work_dir) as directory:
        print(json.dumps(benchmark(args, Path(directory).resolve()), indent=2))


if __name__ == "__main__":
    main()
