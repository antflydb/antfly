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

"""Private, restartable workspace for native recovery publication."""

import errno
import fcntl
import os
import shutil
import stat
from contextlib import contextmanager
from pathlib import Path

from . import operation_control
from .authority import open_pinned
from .evidence import RecoveryDeadlineExceeded, file_generation
from .generations import path_absent

TRANSFER_BYTES = 1024 * 1024
INTERRUPTED_IO = frozenset(
    (errno.EINTR, errno.EIO, errno.ENOSPC, errno.EDQUOT, errno.ESTALE, errno.ETIMEDOUT)
)


def sync_directory(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


class NativeStage:
    def __init__(self, root, plan, resume, limit, *, verify_published=False):
        if verify_published and (resume or limit is not None):
            raise ValueError("published verification cannot copy or resume")
        if limit is not None and limit <= 0:
            raise ValueError("expected positive copy budget")
        self.limit = limit
        self.copied = 0
        self._new_blobs = 0
        self._copy_started = False
        self.root = root
        self.marker = root / (".antfly-stage-v1-" + plan)
        self.verify_published = verify_published
        self.resume = resume
        self.directories = {}
        self.files = set()
        self.references = {}
        self._written_blobs = []
        self._buffer = None

    def transfer_buffer(self):
        if self._buffer is None:
            self._buffer = bytearray(TRANSFER_BYTES)
        return memoryview(self._buffer)

    def check(self, path, kind):
        info = path.lstat()
        if (
            not kind(info.st_mode)
            or info.st_dev != self.device
            or info.st_uid != os.geteuid()
            or info.st_mode & 0o077
        ):
            raise ValueError("unsafe staging path")
        return info

    def locked(self):
        return self._locked(cancelling=False)

    def _check_unpublished(self, validate):
        operation_control.check()
        if not validate() or not path_absent(self.root / "refs"):
            raise ValueError("recovery inputs changed or refs already published")
        for path, inode in self.directories.items():
            if self.check(path, stat.S_ISDIR).st_ino != inode:
                raise ValueError("staging directory changed")

    def cancel(self, validate):
        """Close an unpublished plan without deleting partial recovery data."""
        if not self.resume or self.limit is not None or self.verify_published:
            raise ValueError("expected an existing, unbudgeted staging plan")
        with self._locked(cancelling=True):
            # An empty directory gives us an atomic, plan-bound terminal
            # marker. A lost reply can repeat the sync without opening any
            # donor blob or removing work from another restore attempt.
            self._check_unpublished(validate)
            fd = os.open(self.marker, os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                if not os.path.samestat(
                    os.fstat(fd), self.check(self.marker, stat.S_ISDIR)
                ):
                    raise ValueError("staging marker changed")
                terminal = self.marker / "cancelled"

                def check_members():
                    with os.scandir(fd) as members:
                        if any(entry.name != "cancelled" for entry in members):
                            raise ValueError("unexpected staging marker contents")
                    if terminal in self.directories:
                        with os.scandir(terminal) as entries:
                            if next(entries, None) is not None:
                                raise ValueError(
                                    "unexpected cancellation marker contents"
                                )

                check_members()
                self._check_unpublished(validate)
                operation_control.check()
                try:
                    os.mkdir("cancelled", mode=0o700, dir_fd=fd)
                except FileExistsError:
                    pass
                self.directories[terminal] = self.check(terminal, stat.S_ISDIR).st_ino
                check_members()
                os.fsync(fd)
                self._check_unpublished(validate)
                # The parent and terminal inodes can survive a namespace
                # change during sync or final inventory validation.
                check_members()
            finally:
                os.close(fd)

    @contextmanager
    def _locked(self, *, cancelling):
        operation_control.check()
        creating = not self.resume and not self.verify_published
        if creating:
            self.root.mkdir(mode=0o700)
        fd = os.open(self.root, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            info = os.fstat(fd)
            self.device = info.st_dev
            self.directories[self.root] = info.st_ino
            if self.check(self.root, stat.S_ISDIR).st_ino != info.st_ino:
                raise ValueError("staging directory replaced")
            if creating:
                self.marker.mkdir(mode=0o700)
            self.published = (self.root / "refs").exists()
            if self.verify_published:
                # Only an already complete publication is eligible. Any
                # staging marker will also fail the exact roster check.
                if not self.published:
                    raise ValueError("missing published refs")
                # A publisher can lose its final sync after removing the
                # staging marker. Confirm that removal on the locked root
                # before reauthenticating its contents for a new receipt.
                os.fsync(fd)
                if not os.path.samestat(info, self.check(self.root, stat.S_ISDIR)):
                    raise ValueError("staging directory replaced")
            else:
                self.directories[self.marker] = self.check(
                    self.marker, stat.S_ISDIR
                ).st_ino
                if not cancelling and not path_absent(self.marker / "cancelled"):
                    raise ValueError("native staging cancelled")
                # A previous creator may have exited after mkdir but before
                # either sync. Persist both names before allowing any copy.
                sync_directory(self.root)
                sync_directory(self.root.parent)
            self.refs = Path("refs" if self.published else "refs.pending")
            try:
                yield
            except Exception as exc:
                # Preserve a private partial copy on I/O interruption just
                # as on process exit. Resume uses the actual on-disk length
                # and authenticates every object before publishing refs.
                interrupted = self._copy_started and (
                    isinstance(
                        exc, (InterruptedError, TimeoutError, RecoveryDeadlineExceeded)
                    )
                    or (isinstance(exc, OSError) and exc.errno in INTERRUPTED_IO)
                )
                if (
                    creating
                    and not interrupted
                    and not self.published
                    and os.path.samestat(info, self.root.lstat())
                    and path_absent(self.root / "refs")
                    and path_absent(self.marker / "cancelled")
                ):
                    shutil.rmtree(self.root)
                raise
        finally:
            os.close(fd)

    def directory(self, path):
        if path in self.directories:
            return
        self.directory(path.parent)
        if not self.published:
            path.mkdir(mode=0o700, exist_ok=self.resume)
        self.directories[path] = self.check(path, stat.S_ISDIR).st_ino

    @contextmanager
    def output(self, relative, size):
        operation_control.check()
        path = self.root / relative
        self.directory(path.parent)
        if path in self.files:
            raise ValueError("duplicate staged path")
        self.files.add(path)
        flags = os.O_NOFOLLOW | os.O_NONBLOCK
        try:
            info = self.check(path, stat.S_ISREG)
        except FileNotFoundError:
            if self.published:
                raise
            fd = os.open(path, flags | os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
        else:
            if (
                (not self.resume and not self.verify_published)
                or info.st_nlink != 1
                or info.st_size > size
                or (self.published and info.st_size != size)
            ):
                raise ValueError("invalid staged file")
            fd = os.open(path, flags | (os.O_RDONLY if self.published else os.O_RDWR))
        with os.fdopen(fd, "rb" if self.published else "r+b") as stream:
            opened = os.fstat(fd)
            if not os.path.samestat(opened, self.check(path, stat.S_ISREG)):
                raise ValueError("staged file replaced")
            before = self.copied
            yield stream
            if not self.published:
                stream.flush()
            if self.copied > before:
                # Only blobs appended by this budget contribute to the
                # pending byte count. Pin the flushed descriptor before sync.
                flushed = os.fstat(fd)
                if flushed.st_size != opened.st_size + (self.copied - before):
                    raise ValueError("staged blob length changed")
                self._written_blobs.append((path, file_generation(flushed)))
            if path.parent == self.root / self.refs:
                # The enclosing directory will move from refs.pending to
                # refs. Pin the file by name relative to that inode.
                self.references[path.name] = file_generation(os.fstat(fd))
            if not self.published:
                os.fsync(fd)

    def published_metadata(self, relative, observed, limit):
        """Read a bounded member of a locked, published repository once."""
        if not self.verify_published:
            raise ValueError("expected published recovery verification")
        path = self.root / relative
        self.directory(path.parent)
        size = self.check(path, stat.S_ISREG).st_size
        if size > operation_control.metadata_limit(limit):
            raise ValueError("oversized published metadata")
        with self.output(relative, size) as stream:
            generation = file_generation(os.fstat(stream.fileno()))
            data = stream.read(size)
            if len(data) != size or generation != file_generation(
                os.fstat(stream.fileno())
            ):
                raise ValueError("published metadata changed")
            observed.append((path, generation))
            return data

    def _write(self, stream, data):
        # Buffered I/O can persist a prefix even when the first call raises.
        # Never advance the copy receipt past an incomplete chunk.
        for start in range(0, len(data), TRANSFER_BYTES):
            operation_control.check()
            block = data[start : start + TRANSFER_BYTES]
            self._copy_started = True
            if stream.write(block) != len(block):
                raise OSError(errno.EIO, "partial write")

    def metadata(self, relative, data):
        with self.output(relative, len(data)) as stream:
            # Validate a resumed prefix in bounded chunks. A full manifest
            # can already occupy the metadata limit in the caller.
            prefix = os.fstat(stream.fileno()).st_size
            if prefix > len(data):
                raise ValueError("oversized staged metadata")
            view = memoryview(data)
            if prefix:
                buffer = self.transfer_buffer()
                offset = 0
                while offset < prefix:
                    operation_control.check()
                    count = stream.readinto(buffer[: prefix - offset])
                    if not count or buffer[:count] != view[offset : offset + count]:
                        raise ValueError("staged metadata differs")
                    offset += count
            if prefix < len(view):
                self._write(stream, view[prefix:])
        return self.root / relative

    def complete_blob(self, relative, size):
        """Pin an installed object for retry. Only native verification trusts it."""
        if not self.resume:
            return None
        # The approved-plan pass cannot create directories, register outputs
        # or append to partial files. Check the same private path on both passes.
        path = self.root
        try:
            for part in relative.parent.parts:
                path /= part
                self.check(path, stat.S_ISDIR)
            path /= relative.name
            info = self.check(path, stat.S_ISREG)
        except FileNotFoundError:
            if self.published:
                raise
            return None
        if info.st_nlink != 1 or info.st_size > size:
            raise ValueError("invalid staged file")
        if info.st_size != size:
            if self.published:
                raise ValueError("incomplete published blob")
            return None
        return path, file_generation(info)

    def blob(self, relative, pins, size):
        # The repository verifier authenticates the whole file, including
        # the reused prefix, before any reference becomes visible.
        operation_control.check()
        if budget := operation_control.current():
            if self._new_blobs >= budget.max_rows:
                return False
        self._new_blobs += 1
        with self.output(relative, size) as stream:
            offset = stream.seek(0, os.SEEK_END)
            end = size
            if self.limit is not None:
                end = min(end, offset + self.limit - self.copied)
            if offset < end:
                with open_pinned(pins) as (reader, _):
                    reader.seek(offset)
                    buffer = self.transfer_buffer()
                    while offset < end:
                        operation_control.check()
                        count = reader.readinto(buffer[: end - offset])
                        if not count:
                            raise ValueError("short object")
                        self._write(stream, buffer[:count])
                        offset += count
                        self.copied += count
        return offset == size

    def sync(self):
        for path in reversed(self.directories):
            sync_directory(path)
        self.check_references()

    def pending_bytes(self, validate):
        """Confirm this call's durable copy progress without trusting its payload."""
        self.sync()
        self._check_unpublished(validate)
        # Sync and source validation can both block. Recheck the current
        # paths, including completed blobs from the same bounded transfer.
        for path, expected in self._written_blobs:
            operation_control.check()
            info = self.check(path, stat.S_ISREG)
            if info.st_nlink != 1 or file_generation(info) != expected:
                raise ValueError("staged blob changed before progress receipt")
        self.check_references()
        if not path_absent(self.marker / "cancelled"):
            raise ValueError("native staging cancelled")
        return self.copied

    def check_references(self):
        refs = self.root / self.refs
        for name, generation in self.references.items():
            operation_control.check()
            try:
                info = self.check(refs / name, stat.S_ISREG)
            except FileNotFoundError as exc:
                raise ValueError("staging directory changed") from exc
            if info.st_nlink != 1 or file_generation(info) != generation:
                raise ValueError("staged reference changed")

    def _changed_directory(self, scanned, path, names):
        # Only the root and refs may change during publication. Keep the
        # original inode and check exact names before accepting new timestamps.
        info = self.check(path, stat.S_ISDIR)
        if info.st_ino != scanned[path][1]:
            raise ValueError("staging directory changed")
        scanned[path] = file_generation(info)
        remaining = set(names)
        with os.scandir(path) as entries:
            for entry in entries:
                if entry.name not in remaining:
                    raise ValueError("unexpected staged entry")
                remaining.remove(entry.name)
        if remaining:
            raise ValueError("missing staged entries")

    def publish(self, validate):
        operation_control.check()
        # Compare actual names, including their spelling on case-folding
        # volumes. Never publish extra refs from an interrupted workspace.
        if not self.verify_published:
            self.sync()
        # Consume the expected roster as we enumerate it, without building
        # a second full tree or retaining unexpected entries in memory.
        directories = set(self.directories) - {self.root}
        scanned = {}
        root_names = set()
        for path, inode in self.directories.items():
            info = self.check(path, stat.S_ISDIR)
            if info.st_ino != inode:
                raise ValueError("staging directory changed")
            scanned[path] = file_generation(info)
            with os.scandir(path) as entries:
                for entry in entries:
                    operation_control.check()
                    child = path / entry.name
                    if child in directories:
                        directories.remove(child)
                    elif child in self.files:
                        if self.check(child, stat.S_ISREG).st_nlink != 1:
                            raise ValueError("shared staged file")
                        self.files.remove(child)
                    else:
                        raise ValueError("unexpected staged entry")
                    if path == self.root:
                        root_names.add(entry.name)
        if self.files or directories:
            raise ValueError("missing staged entries")

        def confirm():
            operation_control.check()
            if not validate():
                raise ValueError("recovery inputs changed")
            self.check_references()
            # File pins alone cannot see an additional ref or object.
            for path, generation in scanned.items():
                if file_generation(self.check(path, stat.S_ISDIR)) != generation:
                    raise ValueError("staging directory changed")
            # A final blocking authority or roster scan cannot extend the
            # lease. Once a rename begins, finish its sync before stopping.
            operation_control.check()

        confirm()
        if self.verify_published:
            return
        if not self.published:
            pending = self.root / self.refs
            published = self.root / "refs"
            pending.rename(published)
            self.refs = Path("refs")
            self.published = True
            scanned[published] = scanned.pop(pending)
            root_names.remove(pending.name)
            root_names.add(published.name)
            self._changed_directory(scanned, published, self.references)
            self._changed_directory(scanned, self.root, root_names)
            sync_directory(self.root)
            # Keep the marker for --resume until the renamed selection
            # and its verification inputs have survived directory sync.
            confirm()
        self.marker.rmdir()
        del scanned[self.marker]
        root_names.remove(self.marker.name)
        self._changed_directory(scanned, self.root, root_names)
        sync_directory(self.root)
        # No receipt on uncertainty here. The next process must use
        # --verify-published and authenticate the selection from scratch.
        confirm()
