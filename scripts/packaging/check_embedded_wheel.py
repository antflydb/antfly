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

"""Bind the packaged Python upgrade results to one installed wheel."""

import argparse
import hashlib
import json
import sys
import zipfile
from pathlib import Path
from xml.etree import ElementTree

LIBRARY = "antfly_embedded/_lib/" + (
    "libantfly.dylib" if sys.platform == "darwin" else "libantfly.so"
)
RELEASE_CASES = {
    *(
        f"tests.test_released_plaintext_upgrade::test_released_plaintext_upgrade[{target}-{source}]"
        for target in ("lite", "directory")
        for source in ("directory", "lite-v7-export")
    ),
    "tests.test_protected_tables::test_released_plaintext_field_migration",
    *(
        f"tests.test_protected_tables::test_released_portable_column_interruption[{phase}]"
        for phase in ("import", "copy", "cancel")
    ),
    *(
        f"tests.test_protected_tables::test_verified_migration_preserves_foreign_sidecars[{sidecar}]"
        for sidecar in (
            "table.aflite.lock-marker",
            "table.aflite.aflite-lock-marker",
            ".aflite-lease-publication.lock-marker",
            "table.aflite.lock-hardlink",
            "table.aflite.aflite-lock-symlink",
            "table.aflite.aflite-lock-other-region",
        )
    ),
    *(
        "tests.test_protected_archives::test_protected_archive_after_cold_open_and_nested_redaction"
        f"[{writer}]"
        for writer in ("current-writer", "released-plaintext-v0.3.12")
    ),
}


def sha256(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def verify_installed(wheel, site, pin):
    if sha256(wheel) != pin:
        raise ValueError("wheel changed during qualification")
    shipped = {}
    with zipfile.ZipFile(wheel) as archive:
        for item in archive.infolist():
            name = item.filename
            if not name.startswith("antfly_embedded/") or item.is_dir():
                continue
            if name in shipped or ".." in Path(name).parts:
                raise ValueError("invalid or repeated wheel member")
            with archive.open(item) as stream:
                shipped[name] = hashlib.file_digest(stream, "sha256").hexdigest()
    installed = {
        path.relative_to(site).as_posix(): sha256(path)
        for path in (site / "antfly_embedded").rglob("*")
        if path.is_file() and "__pycache__" not in path.parts
    }
    if (
        not {"antfly_embedded/__init__.py", LIBRARY} <= shipped.keys()
        or installed != shipped
    ):
        raise ValueError("installed binding or library differs from the wheel")
    return {
        "wheel": wheel.name,
        "wheel_sha256": pin,
        "library_sha256": shipped[LIBRARY],
    }


def verified_cases(path):
    report = ElementTree.parse(path)
    cases = report.findall(".//testcase")
    if not cases or any(
        report.find(f".//{tag}") is not None for tag in ("skipped", "failure", "error")
    ):
        raise ValueError("wheel qualification requires passing tests without skips")
    observed = {f"{case.get('classname')}::{case.get('name')}" for case in cases}
    if len(observed) != len(cases) or not RELEASE_CASES <= observed:
        raise ValueError("missing or repeated wheel upgrade cases")
    return len(cases)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    parser.add_argument("--installed", type=Path)
    parser.add_argument("--pin")
    parser.add_argument("--report", action="store_true")
    args = parser.parse_args()
    if args.installed is None and args.pin is None and not args.report:
        print(sha256(args.wheel))
        return
    if not args.installed or not args.pin:
        parser.error("verification requires --installed and --pin")
    result = verify_installed(args.wheel, args.installed, args.pin)
    if args.report:
        result["passed"] = verified_cases(args.installed / "results.xml")
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
