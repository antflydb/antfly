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

"""Produce plaintext upgrade inputs from the v0.3.10 source release.

Use a fresh checkout or git archive of 1a468252d7e22ef84ffb9d00aab4cda7ff6276c9.
Its Zig tree is 4a5f196b5ad70c017ab2d4a6f37f60ca52bcec02 and py/packages/embedded
is 6bf96cf2b093dc4bf7d50cd0ae58bb4eedf17519. In that checkout's zig/ run

    zig build capi -Dembedded-only=true -Dstrip=true -Doptimize=Debug -Dmetal=false \
        -Dcuda=false -Dlite-local-inference-runtime=false -j1

Run this script with that checkout's root and a new output zip as arguments.
Store identities vary per run. Pin the new zip digest in the test after review.
"""

import hashlib
import os
import sys
import tempfile
import zipfile
from pathlib import Path


def main(release: Path, output: Path) -> None:
    source = release / "py/packages/embedded/src"
    library = release / "zig/zig-out/lib" / ("libantfly.dylib" if sys.platform == "darwin" else "libantfly.so")
    os.environ["ANTFLY_LIBRARY"] = str(library.resolve(strict=True))
    sys.path.insert(0, str(source))
    import antfly_embedded as af

    assert Path(af.__file__).resolve().is_relative_to(source)
    af.validate_abi()
    with tempfile.TemporaryDirectory(dir=release) as scratch:
        root = Path(scratch)
        lite, directory, backup = root / "source.aflite", root / "directory", root / "source.afb"
        for path in (lite, directory):
            with af.create(path) if path == lite else af.open(path, storage=af.Storage.DIRECTORY) as db:
                db.batch_json({"inserts": {"root": {"note": "legacyrootvestibule"}}})
                db.create_table("notes", {})
                with db.open_table("notes") as table:
                    table.batch_json({"inserts": {"entry": {"note": "legacydocumentmarigold"}}})
                db.sql("CREATE TABLE entries (id BIGINT PRIMARY KEY, code TEXT, summary TEXT)")
                db.sql(
                    "INSERT INTO entries (_id,id,code,summary) "
                    "VALUES ('first',1,'legacycodevermilion','legacysummaryultramarine')"
                )
                db.sql("CREATE UNIQUE INDEX by_code ON entries(code)")
                assert db.sql("SELECT summary FROM entries WHERE code='legacycodevermilion'")["rows"] == [
                    ["legacysummaryultramarine"]
                ]

        # The v7 Lite file must be exported with its original runtime. Reopen
        # the committed file so the fixture proves the offline recovery path.
        with af.open_readonly(lite) as reader:
            assert reader.lookup("root") == {"note": "legacyrootvestibule"}
            reader.backup_to_file(str(backup))

        with zipfile.ZipFile(output, "x", compression=zipfile.ZIP_DEFLATED) as archive:
            for item in [backup, *sorted(directory.rglob("*"))]:
                if item.is_file() and item.suffix != ".lock":
                    archive.write(item, item.relative_to(root))
    for file in (library, output):
        print(hashlib.sha256(file.read_bytes()).hexdigest(), file.name)


if __name__ == "__main__":
    main(Path(sys.argv[1]).resolve(), Path(sys.argv[2]))
