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

"""Build and verify the Python wheel used in local native restore drills."""

from __future__ import annotations

import hashlib
import re
import shutil
import subprocess
import zipfile
from dataclasses import dataclass
from email.parser import BytesParser
from pathlib import Path

from .key_dependency import valid_nonempty_pin

_VERIFY = """
import hashlib
import importlib.metadata
import sys
import zipfile
from pathlib import Path

wheel, environment, source = map(Path, sys.argv[1:4])
if not sys.flags.isolated or Path(sys.prefix).resolve() != environment:
    raise RuntimeError("restore probe is not using the isolated environment")
if hashlib.sha256(wheel.read_bytes()).hexdigest() != sys.argv[4]:
    raise RuntimeError("SDK wheel changed during installation")
distribution = importlib.metadata.distribution("antfly-sdk")
released_version = sys.argv[5]
if released_version and distribution.version != released_version:
    raise RuntimeError("installed SDK version differs from pinned release")
site = Path(distribution.locate_file("")).resolve()
if not site.is_relative_to(environment):
    raise RuntimeError("SDK distribution is outside the restore environment")
with zipfile.ZipFile(wheel) as archive:
    modules = {p for p in archive.namelist() if p.startswith("antfly/") and p.endswith(".py")}
    if not modules or modules != {p.relative_to(site).as_posix() for p in (site / "antfly").rglob("*.py")}:
        raise RuntimeError("installed SDK modules differ from wheel")
    if not released_version and modules != {p.relative_to(source).as_posix() for p in (source / "antfly").rglob("*.py")}:
        raise RuntimeError("wheel does not contain the checkout's SDK modules")
    for name in modules:
        installed = (site / name).resolve()
        data = archive.read(name)
        if not installed.is_relative_to(site) or installed.read_bytes() != data or (not released_version and (source / name).read_bytes() != data):
            raise RuntimeError(f"SDK module provenance mismatch: {name}")

import antfly
if Path(antfly.__file__).resolve() != site / "antfly/__init__.py":
    raise RuntimeError("imported SDK was not installed from the local wheel")
for name, module in tuple(sys.modules.items()):
    if name.startswith("antfly.") and not Path(module.__file__).resolve().is_relative_to(site / "antfly"):
        raise RuntimeError(f"SDK module imported outside the wheel: {name}")
"""


@dataclass(frozen=True)
class ReleasedWheel:
    path: Path
    version: str
    sha256: str

    @classmethod
    def pinned(cls, path: Path, digest: str) -> ReleasedWheel:
        """Bind a caller-supplied distribution to its independent package pin."""
        match = re.fullmatch(
            r"antfly_sdk-([0-9]+\.[0-9]+\.[0-9]+)-py3-none-any\.whl", path.name
        )
        if not match or not valid_nonempty_pin(digest):
            raise ValueError("expected a stable antfly-sdk wheel and SHA-256")
        version = match[1]
        with path.open("rb") as stream:
            if hashlib.file_digest(stream, "sha256").hexdigest() != digest:
                raise ValueError("released SDK wheel does not match the pinned SHA-256")
            stream.seek(0)
            with zipfile.ZipFile(stream) as archive:
                names = [
                    n for n in archive.namelist() if n.endswith(".dist-info/METADATA")
                ]
                if names != [f"antfly_sdk-{version}.dist-info/METADATA"]:
                    raise ValueError("unexpected released SDK wheel metadata")
                metadata = BytesParser().parsebytes(archive.read(names[0]))
        if metadata.get_all("Name") != ["antfly-sdk"] or metadata.get_all(
            "Version"
        ) != [version]:
            raise ValueError("released SDK metadata differs from wheel name")
        return cls(path, version, digest)


def build(
    root: Path, output: Path, *, release: ReleasedWheel | None = None
) -> tuple[Path, Path]:
    """Return the local wheel and the interpreter to use with -I -c."""
    root = root.resolve(strict=True)
    output = output.resolve(strict=True)
    if not output.is_relative_to(root / "zig/zig-out") or any(output.iterdir()):
        raise ValueError(
            "expected an empty restore package directory under zig/zig-out"
        )
    sdk = root / "py/packages/sdk"
    uv = ["uv"]
    if release:
        # Use prewarmed, locked dependencies and an installed interpreter.
        # Never resolve the SDK from the registry or fall back to the checkout.
        uv.extend(["--offline", "--no-python-downloads"])
        wheel = output / release.path.name
        shutil.copyfile(release.path, wheel)
        digest = release.sha256
        if hashlib.sha256(wheel.read_bytes()).hexdigest() != digest:
            raise ValueError("released SDK wheel changed while staging")
    else:
        subprocess.run(
            ["uv", "build", "--wheel", "--out-dir", output], cwd=sdk, check=True
        )
        (wheel,) = output.glob("antfly_sdk-*.whl")
        digest = hashlib.sha256(wheel.read_bytes()).hexdigest()
    environment = output / "venv"
    subprocess.run(
        [*uv, "venv", "--python", ">=3.11", environment], cwd=sdk, check=True
    )
    python = environment / "bin/python"

    # Keep the SDK itself out of the exported requirements. An editable install
    # would let a probe pass even if the wheel omitted a required module.
    requirements = subprocess.check_output(
        [*uv, "export", "--locked", "--no-dev", "--no-emit-project", "--no-header"],
        cwd=sdk,
        text=True,
    )
    subprocess.run(
        [
            *uv,
            "pip",
            "install",
            "--python",
            python,
            "--require-hashes",
            *(["--no-build"] if release else []),
            "-r",
            "-",
        ],
        input=f"{requirements}\nantfly-sdk @ {wheel.as_uri()} --hash=sha256:{digest}\n",
        text=True,
        cwd=output,
        check=True,
    )
    subprocess.run(
        [
            python,
            "-I",
            "-c",
            _VERIFY,
            wheel,
            environment,
            sdk / "src",
            digest,
            release.version if release else "",
        ],
        cwd=output,
        check=True,
    )
    return wheel, python
