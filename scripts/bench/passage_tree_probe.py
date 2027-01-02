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

"""Linux child for passage_fixed_tree.py, sent to the disposable container."""

import ctypes
import hashlib
import json
import mmap
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

IMMUTABLE = {".afps", ".afvb", ".afvmeta"}


def inventory(root, postings_only=False):
    suffixes = {".afps"} if postings_only else IMMUTABLE
    entries = []
    for path in sorted(
        p for p in root.rglob("*") if p.suffix in suffixes and p.is_file()
    ):
        stat = path.stat()
        entries.append(
            (
                str(path.relative_to(root)),
                stat.st_dev,
                stat.st_ino,
                stat.st_size,
                stat.st_mtime_ns,
            )
        )
    for ext in [".afps"] if postings_only else [".afps", ".afvb"]:
        if not any(row[0].endswith(ext) for row in entries):
            raise ValueError("missing immutable files " + ext)
    return dict(
        files=len(entries),
        bytes=sum(row[3] for row in entries),
        digest=hashlib.sha256(json.dumps(entries).encode()).hexdigest(),
    )


def mutable_digest(root):
    files = []
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ValueError("unexpected fixture symlink")
        if path.is_file() and path.suffix not in IMMUTABLE:
            with path.open("rb") as f:
                digest = hashlib.file_digest(f, "sha256").hexdigest()
                os.fsync(f.fileno())
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
            files.append((str(path.relative_to(root)), digest))
    if not files:
        raise ValueError("missing mutable fixture state")
    return hashlib.sha256(json.dumps(files).encode()).hexdigest()


def clone_storage(root, target):
    def copy_file(source, destination):
        if Path(source).suffix in IMMUTABLE:
            return os.link(source, destination)
        return shutil.copy2(source, destination)

    expected = mutable_digest(root)
    shutil.copytree(root, target, copy_function=copy_file)
    if mutable_digest(target) != expected or inventory(root) != inventory(target):
        raise ValueError("incorrect fixture copy")
    return expected


def storage_files(root):
    # Keep counts separate from the immutable posting/vector identity.
    # A writable reopen can rotate the journal or publish a table.
    result = {k: [0, 0] for k in ("tbl", "journal", "log", "afvw", "afpw", "seg")}
    for path in root.rglob("*"):
        bucket = result.get(path.suffix[1:])
        if bucket is not None and path.is_file() and not path.is_symlink():
            bucket[0] += 1
            bucket[1] += path.stat().st_size
    return result


def file_pages(paths):
    # Sample only our own generated files. A private mapping lets mincore
    # query cache residency without fetching payloads or retaining pages.
    mincore = ctypes.CDLL(None, use_errno=True).mincore
    mincore.argtypes = [ctypes.c_void_p, ctypes.c_size_t, ctypes.c_void_p]
    masks = bytearray()
    for path in paths:
        with (
            path.open("rb") as f,
            mmap.mmap(f.fileno(), 0, access=mmap.ACCESS_COPY) as view,
        ):
            if os.fstat(f.fileno()).st_uid != os.geteuid():
                raise ValueError("fixture is not owned by this user")
            n = (len(view) + mmap.PAGESIZE - 1) // mmap.PAGESIZE
            bits = (ctypes.c_ubyte * n)()
            if mincore(
                ctypes.addressof(ctypes.c_char.from_buffer(view)), len(view), bits
            ):
                raise OSError(ctypes.get_errno(), "mincore")
            masks.extend(bytes(bits).translate(LOW_BIT))
    return len(masks), int.from_bytes(masks, "little")


def child_anon(pid):
    # This is the synthetic DB we spawned. The cgroup also contains the
    # observer and its large pressure allocation. Only export the byte count.
    try:
        with Path(f"/proc/{pid}/status").open() as status:
            for line in status:
                if line.startswith("RssAnon:"):
                    _, value, unit = line.split()
                    if unit != "kB":
                        raise ValueError("unexpected RssAnon unit")
                    return int(value) * 1024
    except (FileNotFoundError, ProcessLookupError):
        pass
    # Our child can already have exited at the last marker.
    return None


LOW_BIT = bytes(i & 1 for i in range(256))


def transitions(samples):
    # A return means present, absent, then present again across samples.
    # Multiple faults between observations cannot be counted this way.
    seen = previous = 0
    for phase, quarter, pages, mask in samples:
        yield dict(
            phase=phase,
            quarter=quarter,
            pages=pages,
            resident=mask.bit_count(),
            returned=(mask & seen & ~previous).bit_count(),
            evicted=(previous & ~mask).bit_count(),
        )
        previous = mask
        seen |= mask


def run(root, args):
    settle = args[0] == "settle"
    before = inventory(root, settle or args[0] == "inventory")
    if args[0] in ("inventory", "frozen"):
        print(json.dumps(before))
        return
    if before["digest"] != (args[2] if settle else args[0]):
        raise ValueError("immutable files changed before start")
    with open("bench", "rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != os.environ["EXPECTED"]:
            raise ValueError("executable changed")
    paths = sorted(root.rglob("*.afps"))
    vectors = sorted(root.rglob("*.afvb"))
    print("passage_files", json.dumps(storage_files(root)), flush=True)
    for path in root.rglob("*"):
        if path.is_file() and not path.is_symlink():
            with path.open("rb") as f:
                os.fsync(f.fileno())
                os.posix_fadvise(f.fileno(), 0, 0, os.POSIX_FADV_DONTNEED)
    release = 0 if settle else int(args[2]) * 1024**2
    held = bytearray(int(args[1]) * 1024**2 - release)
    returning = None
    if release:
        returning = mmap.mmap(-1, release, flags=mmap.MAP_PRIVATE | mmap.MAP_ANONYMOUS)
        for i in range(0, release, mmap.PAGESIZE):
            returning[i] = 1
    for i in range(0, len(held), 4096):
        held[i] = 1
    samples = [("start", 0, *file_pages(paths))]
    vector_samples = [("start", 0, *file_pages(vectors))]
    rss = []
    # The observer sees the existing markers asynchronously. It never
    # stalls a worker at the boundary or reads payloads to count pages.
    with subprocess.Popen(
        ["./bench", "--require-no-skips"],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    ) as proc:
        for line in proc.stdout:
            sys.stdout.buffer.write(line)
            if b"passage_ownership " in line:
                # Keep stage evidence even if the pressure process is killed.
                sys.stdout.buffer.flush()
            if match := re.search(rb"passage_io (\{.*\})$", line):
                part = json.loads(match[1])
                if returning is not None and (part["phase"], part["quarter"]) == (
                    "indexed",
                    4,
                ):
                    # Do not stop or restart the DB. The release can overlap
                    # its next request, so retain all repeat latencies.
                    returning.close()
                    returning = None
                key = (part["phase"], part["quarter"])
                rss.append(
                    dict(phase=key[0], quarter=key[1], anon=child_anon(proc.pid))
                )
                samples.append((*key, *file_pages(paths)))
                vector_samples.append((*key, *file_pages(vectors)))
        if proc.wait():
            raise RuntimeError(f"benchmark failed with status {proc.returncode}")
    if returning is not None:
        returning.close()
        raise ValueError("release boundary missing")
    sys.stdout.buffer.flush()
    if inventory(root, settle) != before:
        raise ValueError("immutable files changed during measurement")
    for record in transitions(samples):
        print("passage_pages", json.dumps(record))
    for record in transitions(vector_samples):
        print("passage_vectors", json.dumps(record))
    for record in rss:
        print("passage_rss", json.dumps(record))


if __name__ == "__main__":
    if Path.cwd() != Path("/fixture") or sys.platform != "linux":
        sys.exit("requires the disposable Linux fixture")
    root = Path("generated-pressure/index")
    if os.environ.get("ANTFLY_BENCH_CLONE_STORAGE") == "1":
        # The DB is closed. Reuse only immutable inodes so every trial
        # retains the existing per-generation identity and cold checks.
        base = Path.cwd()
        with tempfile.TemporaryDirectory(dir=base) as tmp:
            digest = clone_storage(root, Path(tmp) / root)
            print("passage_clone", json.dumps({"digest": digest}), flush=True)
            os.link("bench", Path(tmp) / "bench")
            os.chdir(tmp)
            try:
                run(root, sys.argv[1:])
            finally:
                os.chdir(base)
    else:
        run(root, sys.argv[1:])
