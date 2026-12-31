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

"""Regenerate the three frozen plaintext inputs with Antfly v0.3.12 on macOS arm64.

Unpack the published antfly-embedded_0.3.12_Darwin_arm64.tar.gz under
RELEASE and extract py/packages/embedded/src from tag v0.3.12 (commit
d1030ad86dcd8e123a0b47d0f272fe0e9487c4db) under the same directory.
Use the unmodified executable from antfly_0.3.12_Darwin_arm64.tar.gz.

    python write_plaintext_v0312.py RELEASE CLI NEW_OUTPUT_DIRECTORY

Store identifiers vary. Review the exports and update the SHA-256 pins in
the embedded tests and scripts/recovery/local_transport.py together.
"""

import base64
import gzip
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def lite_export(cli: Path, work: Path, kind: str, schema: dict | None, rows: dict) -> Path:
    file = work / f"{kind}.aflite"
    backup = file.with_suffix(".afb")

    def run(*args):
        subprocess.run([cli, "lite", *args], stdout=subprocess.DEVNULL, check=True)

    run("init", file)
    if schema is not None:
        settings = file.with_suffix(".schema.json")
        settings.write_text(json.dumps(schema))
        run("schema", "set", file, "--file", settings)
    request = file.with_suffix(".json")
    request.write_text(json.dumps({"inserts": rows}))
    run("batch", file, "--file", request)
    run("check", file)
    run("export", file, "--out", backup)
    return backup


def main(release: Path, cli: Path, directory_out: Path) -> None:
    library = release / "lib/libantfly.dylib"
    if sha256(library) != "f08d60b9c5b66ac586fdfa7bee59790be61eccf62392c7b7ee5c76620eb7d1e0":
        raise ValueError("expected the published v0.3.12 embedded library")
    if sha256(cli) != "d9c0ce1e605d2bfba322c27814d4d42c56e60ce7894f3a070f77a74caa22dfb6":
        raise ValueError("expected the published v0.3.12 CLI")
    directory_out.mkdir()
    output = directory_out / "plaintext-v0.3.12.zip"
    source = release / "py/packages/embedded/src"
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
        field = lite_export(cli, root, "field", None, {"a": {"count": 1, "notes": "released-test-value"}})
        (directory_out / "field-v0.3.12.afb").write_bytes(field.read_bytes())
        schema = {
            "version": 1,
            "storage_mode": "relational",
            "default_type": "row",
            "relational_indexes": [{"name": "by_visits", "keys": [{"column": "visits"}]}],
            "document_schemas": {
                "row": {
                    "schema": {
                        "type": "object",
                        "properties": {"visits": {"type": "integer"}, "notes": {"type": "blob"}},
                        "required": ["visits", "notes"],
                        "additionalProperties": False,
                    }
                }
            },
        }
        rows = {}
        for i in range(1025):
            data = b"binary-private-legacy-\x00\xff" + i.to_bytes(4, "little") + b"x" * 1024
            rows[f"row-{i:05d}"] = {"visits": i, "notes": base64.b64encode(data).decode("ascii")}
        columns = lite_export(cli, root, "columns", schema, rows)
        (directory_out / "columns-v0.3.12.afb.gz").write_bytes(gzip.compress(columns.read_bytes(), mtime=0))
        for file in (output, field, columns):
            print(sha256(file), file.name)


if __name__ == "__main__":
    main(*(Path(arg).resolve() for arg in sys.argv[1:]))
