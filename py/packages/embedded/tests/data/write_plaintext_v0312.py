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
import importlib.util
import json
import os
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

# Executable Python sources from py/packages/embedded/src/antfly_embedded
# at d1030ad86dcd8e123a0b47d0f272fe0e9487c4db. An exported source tree is
# sufficient. Do not import cached bytecode or local extensions alongside it.
BINDING_SHA256 = {
    "__init__.py": "e5dab193d9205409d4b6d95d3954db2cf6231e8319aedf2cf2e9fdbb6d34c8bb",
    "_database.py": "7a997649ddbe82159b0ee14fa61e5f3c73e6d06c7a5d1a01f6da6a1b92845f19",
    "_ffi.py": "039e8498e1109d4cfaf61c17cf8e839b2730b6703dadb26adf25a6b0009c03ea",
    "_inference.py": "24255acd3bce64ab8a4dc7e6ae7063a2103a412db28a48ee7a6eeee4c8ebbd34",
    "_json.py": "29a6db4709617bcd27b1405de1fc496f5eb5b99e0405496fb596c050c1a08c98",
    "_library.py": "bd1a3833d5ffa8d899c6ce6cfdcbebf662002020acc267b3086e527ddfa78d7d",
    "_sql.py": "ebd91e1930f7a7aa876883469b0fa5ae529beca4486c748d4405aacc1dc4cb27",
    "dbapi.py": "6e6025f586a8ac158d82ac71c6c431410b68a1afc72b836f14ecedc701c0413d",
    "errors.py": "35665d29c300060a1cedc45802123ecf21e633e1faffd067bb6a0206e80c8944",
}


def sha256(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def load_released_binding(source: Path, library: Path, scratch: Path):
    if any(name == "antfly_embedded" or name.startswith("antfly_embedded.") for name in sys.modules):
        raise ValueError("expected a fresh process without a preloaded embedded binding")
    package = scratch / "binding" / "antfly_embedded"
    package.mkdir(parents=True)
    for name, pin in BINDING_SHA256.items():
        data = (source / "antfly_embedded" / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != pin:
            raise ValueError(f"expected v0.3.12 Python source for {name}")
        (package / name).write_bytes(data)

    os.environ["ANTFLY_LIBRARY"] = str(library.resolve(strict=True))
    sys.path.insert(0, str(package.parent))
    spec = importlib.util.find_spec("antfly_embedded")
    if spec is None or spec.origin != str(package / "__init__.py") or spec.submodule_search_locations != [str(package)]:
        raise ValueError("expected the pinned v0.3.12 Python binding")
    import antfly_embedded as af

    af.validate_abi()
    if not os.path.samefile(af._ffi.get_lib()._name, library):
        raise ValueError("loaded a different embedded library")
    return af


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
    source = release / "py/packages/embedded/src"
    with tempfile.TemporaryDirectory(dir=release) as scratch:
        root = Path(scratch)
        af = load_released_binding(source, library, root)
        directory_out.mkdir()
        output = directory_out / "plaintext-v0.3.12.zip"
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
