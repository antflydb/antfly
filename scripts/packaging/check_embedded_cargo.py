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

"""Exchange authenticated archives between a packaged Rust consumer and Python."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess
import sys
import tarfile
import tempfile
import tomllib
import zipfile

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/release"))
import embedded_cargo  # noqa: E402
import lite_snapshot  # noqa: E402
from release_channels import normalize_release_version, python_version_from_release  # noqa: E402


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def build(work, target, snapshot, version, lib):
    for name in embedded_cargo.CRATES:
        with tarfile.open(snapshot / f"{name}-{version}.crate") as archive:
            archive.extractall(work, filter="data")
    binding = work / f"antfly-embedded-{version}"
    sys_crate = work / f"antfly-embedded-sys-{version}"
    shutil.copyfile(binding / "Cargo.lock", work / "Cargo.lock")
    shutil.copyfile(Path(__file__).with_name("embedded_recovery.rs"), work / "main.rs")
    (work / "Cargo.toml").write_text(f"""
[workspace]
members = ["{binding.name}"]
[package]
name = "antfly-recovery-probe"
version = "0.0.0"
edition = "2024"
[[bin]]
name = "antfly-recovery-probe"
path = "main.rs"
[dependencies]
antfly-embedded = {{ path = "{binding.name}", features = ["libantfly"] }}
serde_json = "1"
[patch.crates-io]
antfly-embedded-sys = {{ path = "{sys_crate.name}" }}
""")
    env = dict(os.environ, ANTFLY_LIB_DIR=str(lib), CARGO_TARGET_DIR=str(target))
    subprocess.run(
        ["cargo", "build", "--offline", "-j1"], cwd=work, env=env, check=True
    )
    # The packaged binding normally resolves sys via the registry. Require
    # the local patch to have won, even when the version is already cached.
    packages = tomllib.loads((work / "Cargo.lock").read_text())["package"]
    for name in embedded_cargo.CRATES:
        matches = [
            (p["version"], p.get("source")) for p in packages if p["name"] == name
        ]
        if matches != [(version, None)]:
            raise ValueError(f"consumer did not resolve the candidate crate: {name}")
    # Run the shipped tests with the wheel's library and relocated plaintext
    # fixture. A source-tree run cannot detect missing files in a crate.
    env["DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"] = str(
        lib
    )
    subprocess.run(
        [
            "cargo",
            "test",
            "--offline",
            "-j1",
            "-p",
            "antfly-embedded",
            "--features",
            "libantfly",
            "--test",
            "protected",
        ],
        cwd=work,
        env=env,
        check=True,
    )
    return target / "debug/antfly-recovery-probe"


def load_wheel(work, wheel, version):
    if lite_snapshot.wheel_identity(wheel) != (
        "antfly-embedded",
        python_version_from_release(version),
    ):
        raise ValueError("wheel package or version differs")
    with zipfile.ZipFile(wheel) as package:
        for name in package.namelist():
            if name.startswith("antfly_embedded/"):
                package.extract(name, work)
    sys.path.insert(0, str(work))
    from antfly_embedded import _ffi, _library

    lib = work / "antfly_embedded/_lib" / _library.library_file_names()[0]
    if _library.find_library() != lib or Path(_ffi.get_lib()._name).resolve() != lib:
        raise ValueError("expected the native library from the supplied wheel")
    return lib


def recover(work, probe, library):
    import antfly_embedded as af

    for key in ("writer", "transfer", "directory", "return", "reader"):
        ring = {"active": key, "keys": [{"id": key, "key": secrets.token_hex(32)}]}
        (work / f"{key}.json").write_text(json.dumps(ring))
    marker = secrets.token_hex(32)
    (work / "marker").write_text(marker)
    payload = secrets.token_hex(160 * 1024)
    source, archive = work / "source.aflite", work / "input.afe"
    with af.create(source, file_keyring=work / "writer.json") as db:
        db.create_table("records", {})
        with db.open_table("records") as records:
            records.batch_json({"inserts": {"doc": {"note": marker, "data": payload}}})
        db.sql("CREATE TABLE orders (note TEXT NOT NULL)")
        db.sql("INSERT INTO orders (_id,note) VALUES ('item',$1)", [marker])
        db.backup_to_file(archive, keyring=work / "transfer.json")
    source.unlink()
    (work / "writer.json").unlink()
    damaged = work / "damaged.afe"
    data = bytearray(archive.read_bytes())
    data[-1] ^= 1
    damaged.write_bytes(data)
    env = os.environ.copy()
    env["DYLD_LIBRARY_PATH" if sys.platform == "darwin" else "LD_LIBRARY_PATH"] = str(
        library.parent
    )
    subprocess.run(
        [probe, "import", sha(archive), sha(damaged)],
        cwd=work,
        env=env,
        check=True,
        timeout=120,
    )
    for path in (archive, damaged, work / "transfer.json"):
        path.unlink()
    subprocess.run([probe, "export"], cwd=work, env=env, check=True, timeout=120)
    shutil.rmtree(work / "directory")
    (work / "directory.json").unlink()
    returned = work / "output.afe"
    destination = work / "target.aflite"
    with af.create(destination, file_keyring=work / "reader.json") as reader:
        reader.import_encrypted_file(
            returned, keyring=work / "return.json", source_sha256=sha(returned)
        )
    returned.unlink()
    (work / "return.json").unlink()
    with af.open_readonly(destination, file_keyring=work / "reader.json") as reader:
        with reader.open_table("records") as records:
            document = records.lookup("doc")
            if document["note"] != marker or document["data"] != payload:
                raise ValueError("document mismatch")
        if reader.sql("SELECT note FROM orders WHERE _id = 'item'")["rows"] != [
            [marker]
        ]:
            raise ValueError("relational mismatch")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--snapshot", type=Path, required=True)
    parser.add_argument("--wheel", type=Path, required=True)
    args = parser.parse_args()
    version = normalize_release_version(args.version)
    crates = embedded_cargo.verify(args.snapshot, version, args.commit)
    target = ROOT / "rs/target"
    target.mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=target) as directory:
        work = Path(directory)
        library = load_wheel(work, args.wheel, version)
        probe = build(work, target, args.snapshot, version, library.parent)
        recover(work, probe, library)
        print(
            json.dumps(
                {
                    "version": version,
                    "commit": args.commit,
                    "crates": crates,
                    "wheel_sha256": sha(args.wheel),
                    "library_sha256": sha(library),
                }
            )
        )


if __name__ == "__main__":
    main()
