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

"""Pair a native Linux qualification archive with its v0.3.12 directory writer."""

import argparse
import json
import os
from pathlib import Path
import platform
import re
import shutil
import subprocess
import sys
import tarfile
import tempfile

from recovery import local_transport as local
from recovery.authority import digest_pinned, open_pinned, pin_file
from recovery.drill_report import require_matrix

# Archive digests from v0.3.12/antfly_zig_checksums.txt. The writer fixture
# independently verifies the extracted library against its published digest.
WRITERS = {
    "arm64": "19139c17a2340bf0716aad03ea40741857d1661a1fa9a3d47b3b9e684aa661db",
    "arm64_gnu": "0a7f36fdcb8674233818abd751f6a2d2c7a4bb7529e87e2039427e2977b688e1",
    "x86_64": "33e3920d37f9064427caed6c481be245bae7342475b1759f0c8e3307ffd42cde",
    "x86_64_gnu": "85430df92ebf802b1e9221e636018261fb3ca0d847cc4ce5d85db6ee9f3bee8b",
}


def native_target():
    # The production ARM musl archive is cross-compiled. Check the Python
    # process that will load the libraries, independently of the builder.
    arch = {"x86_64": "x86_64", "aarch64": "arm64"}.get(platform.machine())
    if sys.platform != "linux" or not arch:
        raise ValueError("expected a native Linux release runner")
    headers = subprocess.check_output(
        ["readelf", "-lW", f"/proc/{os.getpid()}/exe"],
        env=dict(os.environ, LC_ALL="C"),
        text=True,
    )
    match = re.search(r"\[Requesting program interpreter: (.+?)\]", headers)
    loader = Path(match[1]).name if match else ""
    machine = platform.machine()
    if loader == f"ld-musl-{machine}.so.1":
        return arch
    if (
        loader
        == {"arm64": "ld-linux-aarch64.so.1", "x86_64": "ld-linux-x86-64.so.2"}[arch]
    ):
        return arch + "_gnu"
    raise ValueError("unexpected interpreter for Linux archive qualification")


def unpack(path, destination, expected=None):
    pins = pin_file(path)
    digest = digest_pinned(pins)
    if expected is not None and digest != expected:
        raise ValueError("unexpected v0.3.12 archive")
    destination.mkdir(mode=0o700)
    library = destination / "libantfly.so"
    with (
        open_pinned(pins) as (stream, _),
        tarfile.open(fileobj=stream, mode="r|gz") as archive,
    ):
        for member in archive:
            if member.name.removeprefix("./") != "lib/libantfly.so":
                continue
            if not member.isfile() or not member.size or library.exists():
                raise ValueError("invalid or repeated embedded library")
            with archive.extractfile(member) as source, library.open("xb") as out:
                shutil.copyfileobj(source, out)
    if not library.is_file():
        raise ValueError("missing embedded library")
    return library, digest


def qualify(directory, target, commit):
    if target not in WRITERS or native_target() != target:
        raise ValueError("archive does not match native runner")
    if not re.fullmatch("[0-9a-f]{40}", commit):
        raise ValueError("expected a full source commit")
    focus = local.EMBEDDED_WRITER_FOCUS
    cases = sorted(local.expected_cases(local.FOCUSED[focus]))
    with tempfile.TemporaryDirectory() as root:
        previous, previous_sha = unpack(
            directory / f"antfly-embedded_0.3.12_Linux_{target}.tar.gz",
            Path(root) / "writer",
            WRITERS[target],
        )
        candidate, candidate_sha = unpack(
            directory / f"antfly-embedded_0.0.0-qualification_Linux_{target}.tar.gz",
            Path(root) / "candidate",
        )
        _, binding, driver = local.embedded_storage_inputs(focus)
        pins = {
            "embedded": local.fingerprint(candidate)[1],
            "released_embedded": local.fingerprint(previous)[1],
            "python_sdk_source": local._source_digest(binding),
            "upgrade_driver": local._source_digest(driver),
        }
        result = local.qualify_focused(
            None,
            focus,
            embedded_library=candidate,
            released=previous,
            released_sha256=pins["released_embedded"],
        )
        require_matrix(result, "local-loopback/" + focus, pins, cases)
        if result.get("embedded_writer") != {
            "release": "0.3.12",
            "binding": "python-source-tree",
            "expected_cases": cases,
        }:
            raise ValueError("incomplete released writer receipt")
    return {
        "version": 1,
        "source_commit": commit,
        "target": "Linux_" + target,
        "python": platform.python_version(),
        "archive_sha256": {"candidate": candidate_sha, "v0.3.12": previous_sha},
        "upgrade": result,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("target", choices=WRITERS)
    parser.add_argument("commit")
    args = parser.parse_args()
    print(json.dumps(qualify(args.directory, args.target, args.commit), indent=2))
