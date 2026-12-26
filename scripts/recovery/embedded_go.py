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

"""Install a candidate Go binding through an isolated file module proxy."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MODULE = "github.com/antflydb/antfly/go/pkg/embedded"
VERSION = "v0.0.0-local"
REQUIRED = {
    "TestEncryptedLiteSQLConnection",
    "TestManagedDirectoryKeyring",
    "TestPortableArchiveBuffers",
    "TestProtectedDocumentGrantsAndVersions",
    "TestProtectedDocumentSiblingGrants",
    "TestProtectedSQLColumnGrants",
    "TestProtectedFieldRotation",
    "TestProtectedPlaintextMigrationAndHostedRestore",
    "TestProtectedColumnFrame",
    "TestProtectedReleasedFieldMigration",
}


def fingerprint(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(256 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def check(install: Path) -> dict:
    library = (
        install
        / "lib"
        / ("libantfly.dylib" if sys.platform == "darwin" else "libantfly.so")
    )
    native_digest = fingerprint(library)
    package = ROOT / "go/pkg/embedded"
    header = (install / "include/antfly.h").read_bytes()
    if not header or (package / "include/antfly.h").read_bytes() != header:
        raise ValueError("packaged Go header differs from the native installation")
    cache = ROOT / "zig/zig-out"
    cache.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=cache) as workspace:
        work = Path(workspace)
        proxy = work / "proxy"
        versions = proxy / MODULE / "@v"
        versions.mkdir(parents=True)
        (versions / f"{VERSION}.info").write_text(
            json.dumps({"Version": VERSION, "Time": "2000-01-01T00:00:00Z"})
        )
        manifest = (package / "go.mod").read_bytes()
        (versions / f"{VERSION}.mod").write_bytes(manifest)
        archive = versions / f"{VERSION}.zip"
        files = subprocess.check_output(
            ["git", "ls-files", "-z", "--", "."], cwd=package
        )
        with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as z:
            for name in sorted(filter(None, os.fsdecode(files).split("\0"))):
                path = package / name
                if path.is_symlink() or not path.is_file():
                    raise ValueError(f"unexpected Go package entry {name}")
                entry = zipfile.ZipInfo(f"{MODULE}@{VERSION}/{name}")
                entry.compress_type = zipfile.ZIP_DEFLATED
                with path.open("rb") as source, z.open(entry, "w") as output:
                    shutil.copyfileobj(source, output, length=256 * 1024)
        archive_digest = fingerprint(archive)
        go = next(
            line for line in manifest.decode().splitlines() if line.startswith("go ")
        )
        (work / "go.mod").write_text(
            f"module qualification.local/embedded\n\n{go}\n\nrequire {MODULE} {VERSION}\n"
        )
        modules = work / "modules"
        env = dict(
            os.environ,
            GOWORK="off",
            GOFLAGS="-modcacherw",
            GOPROXY=proxy.as_uri(),
            GONOPROXY="none",
            GOSUMDB="off",
            GOMODCACHE=str(modules),
            GOTOOLCHAIN="local",
            CGO_ENABLED="1",
            DYLD_LIBRARY_PATH=str(library.parent),
            LD_LIBRARY_PATH=str(library.parent),
            PKG_CONFIG_PATH=str(install / "lib/pkgconfig"),
        )

        def run(*args):
            return subprocess.check_output(["go", *args], cwd=work, env=env, text=True)

        resolved = run("list", "-mod=mod", "-f", "{{.Dir}}", MODULE).strip()
        if Path(resolved).resolve() != modules / f"{MODULE}@{VERSION}":
            raise ValueError("Go selected a different module")
        try:
            results = run(
                "test",
                "-mod=readonly",
                "-json",
                "-tags",
                "libantfly",
                "-count=1",
                "-run",
                "^TestProtected|^(" + "|".join(sorted(REQUIRED)) + ")$",
                MODULE,
            )
        except subprocess.CalledProcessError as exc:
            print(exc.output)
            raise
        passed = set()
        for line in results.splitlines():
            event = json.loads(line)
            if event.get("Action") == "pass" and event.get("Test"):
                passed.add(event["Test"])
        if missing := REQUIRED - passed:
            raise ValueError(f"missing Go recovery tests: {sorted(missing)}")
        if (
            fingerprint(archive) != archive_digest
            or fingerprint(library) != native_digest
        ):
            raise ValueError("Go package or native library changed during recovery")
        return {
            "module": MODULE,
            "archive_sha256": archive_digest,
            "native_library_sha256": native_digest,
            "passed": sorted(passed),
        }


if __name__ == "__main__":
    print(json.dumps(check(Path(sys.argv[1]).resolve())))
