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

"""Pin recovery profiles and their key material across lifecycle operations."""

import hashlib
import json
import os
import shutil
import stat
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from . import operation_control
from .evidence import (
    VerificationError,
    bounded_recovery_chunks,
    file_generation,
    hash_generation,
    remaining_seconds,
    unique_fields,
)
from .generations import current_generations, recovery_generation


class FileGenerationChanged(ValueError):
    """A pinned descriptor or its directory entry changed during the read."""


def pin_file(path):
    """Keep the configured mount and the file it selected under observation."""
    mount = Path(path).absolute()
    original = recovery_generation(mount)
    target = recovery_generation(mount.resolve(strict=True))
    if original[1] != target[1]:
        raise ValueError("recovery file changed during resolution")
    return tuple(dict.fromkeys((original, target)))


def pin_executable(command):
    """Resolve PATH once and observe both the chosen mount and its target."""
    if isinstance(command, str) and not os.path.dirname(command):
        command = shutil.which(command)
        if command is None:
            raise FileNotFoundError("recovery executable not found on PATH")
    return pin_file(command)


@contextmanager
def open_pinned(observations):
    path, generation = observations[-1]
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(fd)
        if not stat.S_ISREG(info.st_mode) or file_generation(info) != generation:
            raise FileGenerationChanged("recovery file changed before reading")
        yield stream, info.st_size
        if file_generation(os.fstat(fd)) != generation:
            raise FileGenerationChanged("recovery file changed while reading")
    if not current_generations(observations):
        raise FileGenerationChanged("recovery file changed while loading")


def digest_pinned(observations, *, deadline=None):
    """Hash exactly the admitted generation, even if a writer appends data."""
    if deadline is not None:
        remaining_seconds(deadline)
    with open_pinned(observations) as (stream, size):
        digest = hash_generation(stream, size, deadline=deadline).hexdigest()
    if deadline is not None:
        remaining_seconds(deadline)
    return digest


def confirm_recovery_digest(pin, expected, deadline):
    """Recheck a native or preflight digest even on a coarse timestamp volume."""
    digest = hashlib.sha256()
    try:
        with open_pinned([pin]) as (stream, size):
            for chunk in bounded_recovery_chunks(stream, size, deadline):
                digest.update(chunk)
    except InterruptedError:
        raise
    except (OSError, ValueError) as exc:
        raise VerificationError("recovery file changed during verification") from exc
    if digest.hexdigest() != expected:
        raise VerificationError("recovery file changed during verification")


def read_bytes(observations, *, limit=None):
    limit = operation_control.metadata_limit(limit)
    with open_pinned(observations) as (stream, size):
        if limit is not None and size > limit:
            raise ValueError("recovery metadata too large")
        raw = stream.read(size)
        if len(raw) != size:
            raise ValueError("short recovery file")
    operation_control.check()
    return raw


def read_managed_proof(pins):
    """Use the same bounded proof format in preflight and the cold reader."""
    proof = read_bytes(pins, limit=64 * 1024)
    if not proof:
        raise ValueError("invalid managed recovery proof")
    return proof


def read_pinned(path, observed, limit=None):
    """Read metadata once and retain its mount and target until publication."""
    pins = pin_file(path)
    observed.extend(pins)
    return read_bytes(pins, limit=limit)


def read_verified_document(pins, expected, mismatch):
    """Decode only bytes from the approved mount and digest, then recheck the mount."""
    raw = read_bytes(pins)
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError(mismatch)
    document = json.loads(raw, object_pairs_hook=unique_fields)
    if not current_generations(pins):
        raise ValueError("recovery document changed during decoding")
    return document


def read_document(observations):
    return json.loads(read_bytes(observations), object_pairs_hook=unique_fields)


@contextmanager
def inventory_call(pins, *, invalidate=None):
    """Fence a provider call, including a failed reply, to its approved inputs."""
    pins = tuple(pins)

    def check():
        try:
            current = current_generations(pins)
        except OSError:
            current = False
        if not current:
            if invalidate is not None:
                invalidate()
            raise VerificationError("inventory changed during audit") from None

    check()
    try:
        yield
    finally:
        # Even a failed provider request may leave partial evidence.
        check()


def guard_inventory_request(request, pins, *, invalidate=None):
    pins = tuple(pins)

    def invoke(*args, **kwargs):
        with inventory_call(pins, invalidate=invalidate):
            return request(*args, **kwargs)

    return invoke


@dataclass(frozen=True)
class PinnedInventory:
    """Tie parsed provider scope and digest to the same mounted input."""

    pins: tuple
    sha256: str
    document: object

    @classmethod
    def load(cls, path, decode=None, *args, limit=None):
        pins = pin_file(path)
        raw = read_bytes(pins, limit=limit)
        digest = hashlib.sha256(raw).hexdigest()
        document = (
            json.loads(raw, object_pairs_hook=unique_fields)
            if decode is None
            else decode(raw, *args)
        )
        if not current_generations(pins):
            raise ValueError("inventory changed during preflight")
        return cls(pins, digest, document)


def load_recovery_profiles(path, field_names):
    path = path.absolute()
    pins = pin_file(path)
    document = read_document(pins)
    if not isinstance(document, dict) or not document:
        raise ValueError("expected a nonempty object of recovery profiles")
    profiles = {}
    for name, profile in document.items():
        if (
            not name.strip()
            or not isinstance(profile, dict)
            or profile.keys() != field_names
            or any(
                not isinstance(value, str) or not value.strip()
                for value in profile.values()
            )
        ):
            raise ValueError("invalid recovery profile")
        profiles[name] = {
            field: path.parent / value for field, value in profile.items()
        }
    if not current_generations(pins):
        raise ValueError("recovery profiles changed while loading")
    return profiles, pins[0]


def managed_inputs(profile, *, resolved_targets=None, reserve_metadata=None):
    """Resolve the same authority files for preflight and native restore."""
    config = Path(profile["options"]).absolute()
    operator = Path(profile["operator_secret"]).absolute()
    config_pins = pin_file(config)
    files = [config_pins, pin_file(operator)]
    if reserve_metadata is not None:
        reserve_metadata(config_pins[-1][1][2])
    options = read_document(config_pins)
    if not isinstance(options, dict):
        raise ValueError("expected protected table options")
    for field in ("file_keyring", "field_keyring"):
        path = config.parent / options[field]
        files.append(pin_file(path))
        options[field] = str(path)
    observed = [pin for pins in files for pin in pins]
    if not current_generations(observed):
        raise ValueError("managed authority changed while loading")
    if resolved_targets is not None:
        # A durable fleet plan binds configured paths and bytes. Physical
        # mount targets only have to stay fixed within a single invocation.
        resolved_targets.extend(pins[1] for pins in files if len(pins) > 1)
        observed = [pins[0] for pins in files]
    return options, operator, observed
