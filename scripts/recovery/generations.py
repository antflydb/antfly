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

"""Stable file and directory generations for local and hosted recovery checks."""

import hashlib
import os
import re
import stat
from collections.abc import Callable
from dataclasses import dataclass

from . import operation_control
from .evidence import file_generation


def scratch_environment(directory):
    """Keep subprocess temporary files on the caller's staging volume."""
    root = os.path.abspath(directory)
    if not stat.S_ISDIR(os.stat(root).st_mode):
        raise ValueError("expected a recovery scratch directory")
    return dict(os.environ, TMPDIR=root, TMP=root, TEMP=root)


def path_absent(path):
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    return False


MAX_ROOT_FILES = 2 * 1024 * 1024

# Charge live state, including an iterator, path and stat for each open
# directory and the sorted digest list (bytes object, pointers and sort
# workspace) for its children. A directory with no files still costs space.
_DIRECTORY_BYTES = 64 * 1024
_DIGEST_BYTES = 128


@dataclass(frozen=True)
class RootGeneration:
    files: int
    size: int
    digest: bytes
    independent: bool
    single_filesystem: bool
    # Repeat owner checks that file metadata alone cannot represent.
    check_member: Callable[[bytes, os.stat_result], None] | None = None

    def matches(self, path):
        try:
            current = root_generation(
                path,
                self.size,
                self.files,
                independent=self.independent,
                single_filesystem=self.single_filesystem,
                check_member=self.check_member,
            )
            return current == self
        except InterruptedError:
            raise
        except (OSError, ValueError):
            return False


def root_generation(
    root,
    byte_limit,
    file_limit=MAX_ROOT_FILES,
    *,
    independent=False,
    single_filesystem=False,
    visit_file=None,
    check_member=None,
):
    """Local change detector only. The native reader authenticates the bytes."""
    operation_control.check()
    budget = operation_control.current()
    if budget is not None:
        byte_limit = budget.limit("max_bytes", byte_limit)
    workspace = 0

    def charge(amount):
        nonlocal workspace
        operation_control.check()
        workspace += amount
        if budget is not None and workspace > budget.memory_bytes:
            raise ValueError("artifact directory exceeds memory budget")

    path = os.fsencode(root)
    info = os.lstat(path)
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("expected artifact directory")

    device = file_generation(info)[0] if single_filesystem else None

    # Directory iteration order is filesystem-dependent. Sort fixed-size
    # child hashes per directory, releasing each subtree before its sibling.
    # Use a stack so deeply nested object names need no Python recursion.
    files = size = 0
    stack = []
    try:
        charge(_DIRECTORY_BYTES + len(path))
        stack.append((path, info, os.scandir(path), []))
        while stack:
            path, before, entries, children = stack[-1]
            entry = next(entries, None)
            if entry is None:
                operation_control.check()
                entries.close()
                after = os.lstat(path)
                if not stat.S_ISDIR(after.st_mode) or file_generation(
                    before
                ) != file_generation(after):
                    raise ValueError("artifact directory changed")
                digest = hashlib.sha256(b"dir\0" + os.path.basename(path) + b"\0")
                digest.update(repr(file_generation(before)).encode("ascii"))
                children.sort()
                for index, child in enumerate(children):
                    if index % 4096 == 0:
                        operation_control.check()
                    digest.update(child)
                stack.pop()
                charge(-(_DIRECTORY_BYTES + len(path) + len(children) * _DIGEST_BYTES))
                if not stack:
                    return RootGeneration(
                        files,
                        size,
                        digest.digest(),
                        independent,
                        single_filesystem,
                        check_member,
                    )
                stack[-1][3].append(digest.digest())
                continue
            charge(_DIGEST_BYTES)
            info = entry.stat(follow_symlinks=False)
            token = file_generation(info)
            if single_filesystem and token[0] != device:
                raise ValueError("restored artifact crosses filesystem boundary")
            if check_member is not None:
                check_member(entry.path, info)
            if stat.S_ISDIR(info.st_mode):
                charge(_DIRECTORY_BYTES + len(entry.path))
                stack.append((entry.path, info, os.scandir(entry.path), []))
            elif stat.S_ISREG(info.st_mode):
                # A restore must own its files. Retention audits still need
                # to count shared files as dependencies of each source.
                if independent and info.st_nlink != 1:
                    raise ValueError("shared file in restored root")
                files += 1
                size += info.st_size
                if files > file_limit or size > byte_limit:
                    raise ValueError("artifact root exceeds scan limits")
                if visit_file is not None:
                    operation_control.check()
                    visit_file(entry.path, info)
                leaf = hashlib.sha256(b"file\0" + entry.name + b"\0")
                leaf.update(repr(token).encode("ascii"))
                children.append(leaf.digest())
            else:
                raise ValueError("unexpected artifact root member")
    finally:
        for _, _, entries, _ in stack:
            entries.close()


@dataclass(frozen=True)
class ScratchIdentity:
    device: int
    inode: int
    private: bool = False

    def matches(self, path):
        try:
            return scratch_identity(path, private=self.private)[1] == self
        except (OSError, ValueError):
            return False


def scratch_identity(directory, *, private=False):
    """Bind the staging mount without pinning its changing contents."""
    path = os.path.abspath(directory)
    info = os.stat(path, follow_symlinks=not private)
    if private and (info.st_uid != os.geteuid() or info.st_mode & 0o077):
        raise ValueError("expected private recovery scratch directory")
    if not stat.S_ISDIR(info.st_mode):
        raise ValueError("expected a recovery scratch directory")
    return path, ScratchIdentity(info.st_dev, info.st_ino, private)


@dataclass(frozen=True)
class DirectoryListing:
    """Direct members of a restart boundary, independent of filesystem clock ticks."""

    names: frozenset[str]

    def matches(self, path, *, check=None):
        try:
            if not stat.S_ISDIR(path.lstat().st_mode):
                return False
            count = 0
            with os.scandir(path) as entries:
                for entry in entries:
                    if check is not None:
                        check()
                    if entry.name not in self.names:
                        return False
                    count += 1
            return count == len(self.names)
        except InterruptedError:
            raise
        except OSError:
            return False


@dataclass(frozen=True)
class ReservedDirectories:
    """Pin a set of child directories while unrelated cursor files change."""

    pattern: str
    names: frozenset[str]

    def matches(self, path):
        try:
            if not stat.S_ISDIR(path.lstat().st_mode):
                return False
            allowed = re.compile(self.pattern)
            remaining = set(self.names)
            with os.scandir(path) as children:
                for child in children:
                    if not allowed.fullmatch(child.name):
                        continue
                    if child.name not in remaining or not child.is_dir(
                        follow_symlinks=False
                    ):
                        return False
                    remaining.remove(child.name)
            return not remaining
        except OSError:
            return False


def current_generations(sources, *, check=None):
    for path, observed in sources:
        if check is not None:
            check()
        if isinstance(observed, DirectoryListing):
            if not observed.matches(path, check=check):
                return False
        elif isinstance(
            observed, (RootGeneration, ScratchIdentity, ReservedDirectories)
        ):
            if not observed.matches(path):
                return False
        elif observed is None:
            if not path_absent(path):
                return False
        elif file_generation(path.stat()) != observed:
            return False
    return True


def recovery_generation(path):
    info = path.stat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("expected a regular recovery configuration file")
    return path, file_generation(info)
