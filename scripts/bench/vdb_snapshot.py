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

"""Immutable, stopped Docker volume seed for public VectorDBBench trials."""

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from pathlib import Path


def flush_and_release(stream):
    # The Linux helper operates on a stopped volume. DONTNEED is
    # advisory and cannot guarantee a physical read past the host cache.
    os.fsync(stream.fileno())
    os.posix_fadvise(stream.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)


def fingerprint(root, *, release_pages=False, cold_read=False):
    """Bind each regular file to its path, length and content."""
    h = hashlib.sha256()
    size = 0
    for item in sorted(root.rglob("*")):
        if item.is_symlink():
            raise ValueError("unexpected symlink in snapshot")
        if item.is_dir():
            continue
        if not item.is_file():
            raise ValueError("unexpected snapshot entry")
        length = item.stat().st_size
        h.update(json.dumps([str(item.relative_to(root)), length]).encode())
        with item.open("rb") as f:
            if cold_read:
                flush_and_release(f)
            while chunk := f.read(1024 * 1024):
                h.update(chunk)
            if release_pages:
                flush_and_release(f)
        size += length
    if not size:
        raise ValueError("empty snapshot")
    return {"bytes": size, "sha256": h.hexdigest()}


def verify_seed(root):
    first = fingerprint(root, release_pages=True)
    second = fingerprint(root)
    if first != second:
        raise ValueError(f"unstable snapshot source first={first} second={second}")
    return first


def clone(source, destination, expected, *, cold_read=False):
    if any(destination.iterdir()):
        raise ValueError("destination must be empty")
    if shutil.disk_usage(destination).free < expected["bytes"] + 18 * 2**30:
        raise OSError("insufficient snapshot headroom")
    shutil.copytree(source, destination, symlinks=True, dirs_exist_ok=True)
    observed = fingerprint(destination, cold_read=cold_read)
    if observed != expected:
        # Only reread the stopped source on failure. A bad copy alone does
        # not establish that the seed must be rebuilt.
        original = fingerprint(source)
        reason = "source drift" if original != expected else "copy mismatch"
        raise ValueError(
            f"snapshot content mismatch ({reason}) "
            f"expected={expected} source={original} destination={observed}"
        )


def volume(container, state):
    if not re.fullmatch(r"af-scale-[0-9a-f]{12}", container):
        raise ValueError("unexpected container name")
    (info,) = json.loads(subprocess.check_output(["docker", "inspect", container]))
    if info["State"]["Status"] != state or (
        state == "exited" and info["State"]["ExitCode"] != 0
    ):
        raise ValueError("unexpected snapshot container state")
    (mount,) = [m for m in info["Mounts"] if m["Destination"] == "/data"]
    if mount["Type"] != "volume" or not re.fullmatch(r"[0-9a-f]{64}", mount["Name"]):
        raise ValueError("expected an anonymous data volume")
    return mount["Name"]


def helper(source, target=None, expected=None, *, verify=False):
    if verify and (target or expected is not None):
        raise ValueError("seed verification requires a read-only source")
    args = [
        "docker",
        "run",
        "--rm",
        "-i",
        "--network=none",
        "--read-only",
        "--mount",
        f"type=volume,src={source},dst=/source,readonly",
    ]
    if target:
        if source == target:
            raise ValueError("snapshot aliases destination")
        args.extend(["--mount", f"type=volume,src={target},dst=/target"])
    args.extend(
        [
            "python:3.12-alpine",
            "python",
            "-B",
            "-",
            json.dumps("verify" if verify else expected),
        ]
    )
    result = subprocess.check_output(
        args, input=Path(__file__).read_bytes(), timeout=3600
    )
    if not target:
        return json.loads(result)


def create_seed(root, receipt, witness, last):
    from vdb_scale_inputs import digest

    source = volume(receipt["container"], "exited")
    seed = {
        key: receipt[key]
        for key in (
            "container",
            "preload",
            "rows",
            "binary_sha256",
            "input_manifest_sha256",
            "ordered_sha256",
            "driver_sha256",
            "batch",
        )
    }
    seed.update(
        version=1,
        volume=source,
        contents=helper(source, verify=True),
        serve_witness=witness,
        last_id=last,
        ids_sha256=digest(root / "ids.bin"),
    )
    tmp = root / "seed.tmp"
    tmp.write_text(json.dumps(seed, sort_keys=True, indent=2))
    tmp.replace(root / "seed.json")


def load_seed(root, preload, manifest):
    seed = json.loads((root / "seed.json").read_text())
    if (
        seed["version"] != 1
        or seed["rows"] != 1_000_000
        or seed["preload"] != preload
        or seed["input_manifest_sha256"] != manifest
    ):
        raise ValueError("incompatible snapshot")
    return seed


def restore_seed(root, seed, container, size):
    ids = bytearray((root / "ids.bin").read_bytes())
    if (
        len(ids) != size
        or hashlib.sha256(ids).hexdigest() != seed["ids_sha256"]
        or ids.count(1) != seed["rows"]
        or ids.count(0) != size - seed["rows"]
        or not 0 <= seed["last_id"] < size
        or not ids[seed["last_id"]]
    ):
        raise ValueError("snapshot ID mismatch")
    source = volume(seed["container"], "exited")
    if source != seed["volume"]:
        raise ValueError("snapshot volume changed")
    helper(source, volume(container, "created"), seed["contents"])
    return ids


if __name__ == "__main__":
    expected = json.loads(sys.argv[1])
    if expected == "verify":
        print(json.dumps(verify_seed(Path("/source"))))
    elif expected is None:
        print(json.dumps(fingerprint(Path("/source"))))
    else:
        clone(Path("/source"), Path("/target"), expected, cold_read=True)
