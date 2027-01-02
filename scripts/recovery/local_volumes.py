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

"""Disposable encrypted voter filesystems and bounded offline physical recovery."""

import gzip
import hashlib
import importlib.util
import os
import secrets
import stat
import tarfile
import tempfile
import time
import zlib
from contextlib import ExitStack, closing, contextmanager
from dataclasses import dataclass
from pathlib import Path

from .authority import digest_pinned, open_pinned, pin_file
from .evidence import (
    bounded_recovery_chunks,
    canonical_json_sha256,
    file_generation,
    remaining_seconds,
)
from .key_dependency import valid_nonempty_pin
from .spool import BLOCK, encrypted_spool

LIMIT = 128 * 1024 * 1024
VOLUME_OVERHEAD = 12 + 16
_VOLUME_BYTES = 1 << 30
_DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
_FIELDS = {
    "voter",
    "source_sha256",
    "restored_sha256",
    "archive_bytes",
    "sha256",
    "capture_sha256",
}


def _capture_digest(binding, row):
    # The live worker alone holds the temporary archive key. As with the other
    # offline receipts, verify the enclosing report against an independent pin.
    return canonical_json_sha256(
        [
            "antfly/local-volume-capture/v1",
            binding.hex(),
            row["voter"],
            row["source_sha256"],
            row["restored_sha256"],
            row["archive_bytes"],
            row["sha256"],
        ]
    )


def _validate_inputs(sources, bindings):
    if (
        type(sources) is not dict
        or type(bindings) is not dict
        or len(sources) != 6
        or bindings.keys() != sources.keys()
        or any(type(v) is not int or v < 1 for v in (*sources, *bindings))
        or not all(map(valid_nonempty_pin, sources.values()))
        or len(set(sources.values())) != len(sources)
        or any(type(b) is not bytes or len(b) != 32 for b in bindings.values())
        or len(set(bindings.values())) != len(sources)
    ):
        raise ValueError("invalid source volumes or voter bindings")


def verify_captures(rows, source_identities, bindings):
    """Validate the complete source-to-replacement inventory and return its pins."""
    _validate_inputs(source_identities, bindings)
    if type(rows) is not list or len(rows) != len(source_identities):
        raise ValueError("incomplete physical volume recovery")
    used = set(source_identities.values())
    archives = set()
    restored = {}
    for row in rows:
        if type(row) is not dict or row.keys() != _FIELDS:
            raise ValueError("invalid physical capture fields")
        voter = row["voter"]
        if (
            type(voter) is not int
            or voter not in source_identities
            or voter in restored
            or row["source_sha256"] != source_identities[voter]
            or not valid_nonempty_pin(row["restored_sha256"])
            or row["restored_sha256"] in used
            or type(row["archive_bytes"]) is not int
            or not VOLUME_OVERHEAD < row["archive_bytes"] <= LIMIT + VOLUME_OVERHEAD
            or not valid_nonempty_pin(row["sha256"])
            or row["sha256"] in archives
            or row["capture_sha256"] != _capture_digest(bindings[voter], row)
        ):
            raise ValueError("physical capture differs from voter inventory")
        archives.add(row["sha256"])
        used.add(row["restored_sha256"])
        restored[voter] = row["restored_sha256"]
    return restored


def seal(key, path, chunks, identity):
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    nonce = secrets.token_bytes(12)
    encryptor = Cipher(algorithms.AES(key), modes.GCM(nonce)).encryptor()
    encryptor.authenticate_additional_data(identity)
    digest = hashlib.sha256()
    original = hashlib.sha256()
    size = 0
    with path.open("xb") as out:

        def write(data):
            if out.write(data) != len(data):
                raise OSError("short physical backup write")
            digest.update(data)

        write(nonce)
        for chunk in chunks:
            size += len(chunk)
            if size > LIMIT:
                raise ValueError("invalid fixture size")
            original.update(chunk)
            write(encryptor.update(chunk))
        if not size:
            raise ValueError("invalid fixture size")
        write(encryptor.finalize())
        write(encryptor.tag)
        out.flush()
        os.fsync(out.fileno())
    return size + VOLUME_OVERHEAD, digest.hexdigest(), original.digest()


def _decrypt(source, key, identity, size, receipt):
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

    nonce = source.read(12)
    if len(nonce) != 12:
        raise RuntimeError("physical archive changed")
    decryptor = Cipher(algorithms.AES(key), modes.GCM(nonce)).decryptor()
    decryptor.authenticate_additional_data(identity)
    digest = hashlib.sha256(nonce)
    remaining = size - VOLUME_OVERHEAD
    buffer = memoryview(bytearray(min(BLOCK, remaining)))
    while remaining:
        count = source.readinto(buffer[:remaining])
        if not count:
            raise RuntimeError("physical archive changed")
        remaining -= count
        digest.update(buffer[:count])
        yield decryptor.update(buffer[:count])
    tag = source.read(17)
    if len(tag) != 16:
        raise RuntimeError("physical archive changed")
    digest.update(tag)
    if size != receipt["archive_bytes"] or digest.hexdigest() != receipt["sha256"]:
        raise RuntimeError("physical archive changed")
    decryptor.finalize_with_tag(tag)


def verify_capture(key, pins, identity, receipt, expected_digest):
    # Only a local digest sees provisional bytes. Exhaust the decoder to
    # validate the receipt and GCM tag before accepting the stream. Restore
    # requires a rewindable, fully authenticated reader and uses unseal.
    observed = hashlib.sha256()
    with open_pinned(pins) as (source, size):
        if size != receipt["archive_bytes"] or not (
            VOLUME_OVERHEAD < size <= LIMIT + VOLUME_OVERHEAD
        ):
            raise RuntimeError("physical archive changed")
        for chunk in _decrypt(source, key, identity, size, receipt):
            observed.update(chunk)
            del chunk  # Release the plaintext before decrypting the next block.
    if observed.digest() != expected_digest:
        raise RuntimeError("backup verification failed")


@contextmanager
def unseal(key, pins, identity, receipt):
    # Do not expose provisional GCM plaintext to the restore. The spool encrypts
    # every block with a fresh temporary key and exhausts _decrypt, including
    # the final tag and receipt checks, before it exposes a reader.
    path, _ = pins[-1]
    with open_pinned(pins) as (source, size):
        if not VOLUME_OVERHEAD < size <= LIMIT + VOLUME_OVERHEAD:
            raise ValueError("invalid sealed fixture size")
        chunks = _decrypt(source, key, identity, size, receipt)
        with encrypted_spool(path.parent, size - VOLUME_OVERHEAD, chunks) as reader:
            yield reader


def _encrypted_disk(name):
    # Import the live fixture lazily so saved reports need neither pytest nor
    # mount privileges. A missing platform or opt-in must fail the live drill.
    path = Path(__file__).resolve().parents[2] / "zig/e2e/antfly/encrypted_volumes.py"
    spec = importlib.util.spec_from_file_location("encrypted_volumes", path)
    fixture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(fixture)
    if reason := fixture.volume_skip_reason():
        raise RuntimeError(reason)
    # Leave room above the engine's admission floor after filesystem overhead.
    return fixture.encrypted_disk(name)


@dataclass(frozen=True)
class _Volume:
    path: Path
    device: int
    backing: tuple[int, int]
    identity: str


def _observe(path):
    mount = path.parent
    # encrypted_disk verifies the actual APFS or dm-crypt attachment. Retain
    # both the mounted device and its private image, since device numbers can
    # be recycled immediately after a successful detach.
    images = [mount.parent / name for name in ("disk.sparseimage", "disk.luks")]
    images = [image for image in images if os.path.lexists(image)]
    if len(images) != 1 or not mount.is_mount() or path.resolve(strict=True) != path:
        raise RuntimeError("missing or replaced voter mount")
    image = images[0]
    root, data, backing = mount.lstat(), path.lstat(), image.lstat()
    if (
        not stat.S_ISDIR(data.st_mode)
        or data.st_dev != root.st_dev
        or not stat.S_ISREG(backing.st_mode)
        or backing.st_nlink != 1
        or backing.st_size == 0
    ):
        raise RuntimeError("unexpected voter image or directory")
    identity = canonical_json_sha256(
        [
            "antfly/local-volume/v1",
            str(path),
            root.st_dev,
            root.st_ino,
            data.st_ino,
            str(image),
            backing.st_dev,
            backing.st_ino,
        ]
    )
    return _Volume(path, root.st_dev, (backing.st_dev, backing.st_ino), identity)


@contextmanager
def _directory(root, relative="."):
    """Open only real components below the pinned data mount."""
    fd = os.open(root, _DIRECTORY)
    try:
        device = os.fstat(fd).st_dev
        for part in Path(relative).parts:
            if part in ("..", "/"):
                raise ValueError("invalid volume member")
            child = os.open(part, _DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
            if os.fstat(fd).st_dev != device:
                raise ValueError("nested voter mount")
        yield fd
    finally:
        os.close(fd)


def _inventory(root):
    # Bound both per-entry metadata and the logical expansion of sparse data.
    # Names come only from the stopped source, never from an archive decoder.
    members = {}
    names = size = 0
    device = root.lstat().st_dev

    def visit(directory):
        nonlocal names, size
        with _directory(root, directory) as fd, os.scandir(fd) as entries:
            for entry in entries:
                name = directory / entry.name
                names += len(os.fsencode(name))
                if len(members) >= 16384 or names > 2 << 20 or len(name.parts) > 64:
                    raise ValueError("oversized volume inventory")
                info = entry.stat(follow_symlinks=False)
                if info.st_dev != device:
                    raise ValueError("nested voter mount")
                if stat.S_ISREG(info.st_mode) and info.st_nlink == 1:
                    size += info.st_size
                    if size > _VOLUME_BYTES:
                        raise ValueError("oversized physical volume")
                elif not stat.S_ISDIR(info.st_mode):
                    raise ValueError("expected a private regular file or directory")
                members[name] = (file_generation(info), info.st_mode)
                if stat.S_ISDIR(info.st_mode):
                    visit(name)

    visit(Path("."))
    if not size:
        raise ValueError("empty voter data directory")
    return dict(sorted(members.items()))


def _header(name, generation, mode):
    info = tarfile.TarInfo(name.as_posix())
    info.mode = mode & 0o777
    info.mtime = generation[3] // 1_000_000_000
    if stat.S_ISDIR(mode):
        info.type = tarfile.DIRTYPE
    else:
        info.size = generation[2]
    return info.tobuf(format=tarfile.PAX_FORMAT)


def _tar(root, members):
    deadline = time.monotonic() + 90
    for name, (generation, mode) in members.items():
        remaining_seconds(deadline)
        yield _header(name, generation, mode)
        if stat.S_ISDIR(mode):
            continue
        with _directory(root, name.parent) as parent:
            fd = os.open(
                name.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent
            )
            with os.fdopen(fd, "rb") as stream:
                info = os.fstat(fd)
                if (
                    info.st_nlink != 1
                    or file_generation(info) != generation
                    or info.st_mode != mode
                ):
                    raise RuntimeError("volume file changed before capture")
                yield from bounded_recovery_chunks(
                    stream, info.st_size, deadline, block_size=BLOCK
                )
                if file_generation(os.fstat(fd)) != generation:
                    raise RuntimeError("volume file changed during capture")
        yield bytes(-generation[2] % tarfile.BLOCKSIZE)
    yield bytes(2 * tarfile.BLOCKSIZE)


def _archive(root, members):
    compressor = zlib.compressobj(level=1, wbits=31)
    for chunk in _tar(root, members):
        data = compressor.compress(chunk)
        for start in range(0, len(data), BLOCK):
            yield data[start : start + BLOCK]
    yield compressor.flush()


def _restore(root, members, reader):
    # The verified stream must match the exact canonical tar headers that
    # were captured. Never let an archive select a path, link or device.
    deadline = time.monotonic() + 90
    with gzip.GzipFile(fileobj=reader, mode="rb") as source:

        def expect(data):
            if source.read(len(data)) != data:
                raise ValueError("unexpected physical archive member")

        for name, (generation, mode) in members.items():
            remaining_seconds(deadline)
            expect(_header(name, generation, mode))
            with _directory(root, name.parent) as parent:
                if stat.S_ISDIR(mode):
                    os.mkdir(name.name, 0o700, dir_fd=parent)
                    continue
                flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW
                fd = os.open(name.name, flags, 0o600, dir_fd=parent)
                with os.fdopen(fd, "wb") as out:
                    remaining = generation[2]
                    while remaining:
                        remaining_seconds(deadline)
                        block = source.read(min(remaining, BLOCK))
                        if not block:
                            raise ValueError("truncated physical archive")
                        if block.count(0) == len(block):
                            out.seek(len(block), os.SEEK_CUR)
                        elif out.write(block) != len(block):
                            raise OSError("short physical restore write")
                        remaining -= len(block)
                    out.truncate(generation[2])
                    out.flush()
                    os.fchmod(fd, mode & 0o777)
                    os.utime(fd, ns=(generation[3], generation[3]))
                    os.fsync(fd)
                expect(bytes(-generation[2] % tarfile.BLOCKSIZE))
        expect(bytes(2 * tarfile.BLOCKSIZE))
        if source.read(1):
            raise ValueError("unexpected physical archive tail")
    for name, (generation, mode) in reversed(members.items()):
        if stat.S_ISDIR(mode):
            with _directory(root, name) as fd:
                os.fchmod(fd, mode & 0o777)
                os.utime(fd, ns=(generation[3], generation[3]))


def _verify_restored(root, expected):
    # Re-read every file after the last transfer, including voters restored
    # earlier. The original digest covers the canonical tar headers and bytes.
    members = _inventory(root)
    observed = hashlib.sha256()
    for chunk in _archive(root, members):
        observed.update(chunk)
    if observed.digest() != expected:
        raise RuntimeError("restored voter differs from captured volume")
    return members


@dataclass(frozen=True, repr=False)
class _Capture:
    key: bytes
    members: dict
    receipt: dict
    original: bytes
    pins: tuple


class VoterVolumes:
    """One isolated encrypted data directory per voter in a local drill."""

    def __init__(self, workspace: Path, voters: tuple[int, ...]):
        if (
            not voters
            or any(type(v) is not int or v < 1 for v in voters)
            or len(set(voters)) != len(voters)
        ):
            raise ValueError("invalid voter roster")
        self.workspace = workspace
        self.voters = tuple(voters)
        self.paths: dict[int, Path] = {}
        self.identities: dict[int, str] = {}
        self._volumes = {}
        self._stack = ExitStack()

    def _mount(self, stack):
        volumes = {}
        for voter in self.voters:
            root, _ = stack.enter_context(_encrypted_disk(f"voter-{voter}"))
            if not root.is_mount():
                raise RuntimeError("encrypted voter mount unavailable")
            path = root / "data"
            path.mkdir(mode=0o700)
            # Keep an fd open to prevent reuse of the inode if a caller
            # accidentally removes and recreates this directory.
            stack.enter_context(_directory(path))
            volume = _observe(path)
            if any(
                volume.device == previous.device or volume.backing == previous.backing
                for previous in volumes.values()
            ):
                raise RuntimeError("reused voter device or backing image")
            volumes[voter] = volume
        return volumes

    def _publish(self, volumes, stack):
        self._volumes = volumes
        self.paths = {v: volume.path for v, volume in volumes.items()}
        self.identities = {v: volume.identity for v, volume in volumes.items()}
        self._stack = stack.pop_all()

    def __enter__(self):
        if self._volumes:
            raise RuntimeError("voter volumes already active")
        with ExitStack() as stack:
            self._publish(self._mount(stack), stack)
        return self

    def __exit__(self, *_):
        self._close()

    def _close(self):
        self._volumes = {}
        self.paths = {}
        self.identities = {}
        self._stack.close()

    def check(self):
        if (
            self.paths.keys() != set(self.voters)
            or self.identities.keys() != self.paths.keys()
        ):
            raise RuntimeError("incomplete active voter inventory")
        for voter, path in self.paths.items():
            expected = self._volumes[voter]
            if (
                expected.path != path
                or expected.identity != self.identities[voter]
                or _observe(path) != expected
            ):
                raise RuntimeError("voter volume identity changed")

    def replace(self, bindings: dict[int, bytes], *, verify_stopped):
        """Call after shutting down the voters. Publish only a complete new fleet."""
        self.check()
        sources = self.identities.copy()
        _validate_inputs(sources, bindings)
        associated = bindings.copy()
        verify_stopped()
        with tempfile.TemporaryDirectory(
            dir=self.workspace, prefix="physical-"
        ) as directory:
            captures = {}
            for voter, root in self.paths.items():
                key = secrets.token_bytes(32)
                path = Path(directory) / str(voter)
                members = _inventory(root)
                with closing(_archive(root, members)) as chunks:
                    size, digest, original = seal(key, path, chunks, associated[voter])
                receipt = dict(
                    voter=voter,
                    source_sha256=sources[voter],
                    archive_bytes=size,
                    sha256=digest,
                )
                pins = pin_file(path)
                verify_capture(key, pins, associated[voter], receipt, original)
                captures[voter] = _Capture(key, members, receipt, original, pins)

            # A late failure must leave *all* original mounts in place. Check
            # every archive and stopped source again after the final capture.
            for voter, capture in captures.items():
                if digest_pinned(capture.pins) != capture.receipt["sha256"]:
                    raise RuntimeError("physical archive changed")
                if _inventory(self.paths[voter]) != capture.members:
                    raise RuntimeError("voter changed during capture")
            self.check()
            if associated != bindings:
                raise RuntimeError("voter bindings changed during capture")
            verify_stopped()
            previous = tuple(self.paths.values())
            self._close()
            if any(path.parent.is_mount() for path in previous):
                raise RuntimeError("source voter still mounted")

            with ExitStack() as stack:
                replacements = self._mount(stack)
                rows = []
                for voter, volume in replacements.items():
                    capture = captures[voter]
                    if volume.path in previous or volume.identity in sources.values():
                        raise RuntimeError("reused source voter volume")
                    with unseal(
                        capture.key, capture.pins, associated[voter], capture.receipt
                    ) as reader:
                        _restore(volume.path, capture.members, reader)
                    receipt = dict(capture.receipt, restored_sha256=volume.identity)
                    receipt["capture_sha256"] = _capture_digest(
                        associated[voter], receipt
                    )
                    rows.append(receipt)
                verify_captures(rows, sources, bindings)
                verified = {
                    voter: _verify_restored(volume.path, captures[voter].original)
                    for voter, volume in replacements.items()
                }
                # The first voter may change during the last archive read.
                # Reconcile all six generations and mounts before publishing.
                for voter, volume in replacements.items():
                    if (
                        _observe(volume.path) != volume
                        or _inventory(volume.path) != verified[voter]
                    ):
                        raise RuntimeError("replacement voter volume changed")
                self._publish(replacements, stack)
                return rows
