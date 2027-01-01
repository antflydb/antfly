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

"""Durable drill boundaries for local release qualification.

These private, create-only checkpoints never serve as release reports. The
caller must supply an independent digest and revalidate the entire prefix.
"""

import hashlib
import os
import stat
import sys
from contextlib import contextmanager
from dataclasses import dataclass

from . import operation_control
from .authority import PinnedInventory
from .evidence import file_generation, publish_checkpoint_bytes
from .operations import check_checkpoint_directory, locked_checkpoint_directory

_MAX_BYTES = 16 << 20


def _private_generation(path, directory):
    info = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_uid != os.geteuid()
        or info.st_mode & 0o077
        or info.st_nlink != 1
    ):
        raise ValueError("expected a private release checkpoint")
    return file_generation(info)


@dataclass
class Journal:
    directory: int
    targets: tuple
    generations: list

    def check(self):
        operation_control.check()
        check_checkpoint_directory(self.targets[0], self.directory)
        for path, generation in zip(self.targets, self.generations):
            if _private_generation(path, self.directory) != generation:
                raise ValueError("release checkpoint changed during verification")

    def load(self, approved):
        self.check()
        if not self.generations:
            if approved is not None:
                raise ValueError("no release checkpoint to resume")
            return None
        if approved is None:
            raise ValueError("resume requires an approved checkpoint SHA-256")
        path = self.targets[len(self.generations) - 1]
        source = PinnedInventory.load(path, limit=_MAX_BYTES)
        if source.sha256 != approved or source.pins[-1][1] != self.generations[-1]:
            raise ValueError("release checkpoint differs from approved digest")
        self.check()
        return source.document

    def publish(self, document, check_inputs):
        def guard():
            self.check()
            check_inputs()

        guard()
        encoded = bytearray()
        limit = operation_control.metadata_limit(_MAX_BYTES)
        for chunk in operation_control.report_chunks(
            document, limit - 1, sort_keys=True
        ):
            encoded.extend(chunk.encode("ascii"))
        encoded.extend(b"\n")
        target = self.targets[len(self.generations)]
        # Resume requires the latest independent digest. Once installed,
        # finish checking and announcing this cut before honoring a stop.
        with operation_control.checkpoint_publication() as begin:
            generation = publish_checkpoint_bytes(
                self.directory,
                target,
                encoded,
                check_current=guard,
                before_publish=begin,
            )
            self.generations.append(generation)
            guard()
            print(
                f"encryption progress completed={len(self.generations)} "
                f"checkpoint_sha256={hashlib.sha256(encoded).hexdigest()}",
                file=sys.stderr,
                flush=True,
            )


@contextmanager
def journal(root, names):
    # The final drill publishes the complete release report, never progress.
    targets = tuple(
        root / f"{index:02d}-{name}.json" for index, name in enumerate(names[:-1], 1)
    )
    with locked_checkpoint_directory(targets[0], writable=True) as directory:
        generations = []
        for index, path in enumerate(targets):
            try:
                generation = _private_generation(path, directory)
            except FileNotFoundError:
                continue
            if index != len(generations):
                raise ValueError("noncontiguous release checkpoints")
            generations.append(generation)
        yield Journal(directory, targets, generations)
