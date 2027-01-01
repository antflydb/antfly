#!/usr/bin/env python3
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

"""Collect stopped checksummed Raft containers with protected directory transfers."""

import argparse
import hashlib
import json
from pathlib import Path
import struct
import sys

from recovery import raft_transfer
from recovery.authority import open_pinned
from recovery.evidence import hash_generation
from recovery.generations import current_generations, recovery_generation
from recovery.key_dependency import RAFT_TRANSFER_FORMAT
from recovery.retained_inventory import inventory


_HEADER = struct.Struct("<8sIIQQQ32sQ32s")


def _pin(row):
    """Check the public v2 framing only. The native auditor opens the transfer."""
    observed = recovery_generation(Path(row["path"]))
    with open_pinned([observed]) as (stream, total):
        raw = stream.read(_HEADER.size)
        if len(raw) != _HEADER.size:
            raise ValueError("short Raft transfer header")
        magic, version, size, index, term, length, digest, witness_len, pin = (
            _HEADER.unpack(raw)
        )
        if (
            (magic, version, size) != (b"AFRSPAY\0", 2, _HEADER.size)
            or (index, term, digest.hex()) != (row["index"], row["term"], row["digest"])
            or not 0 < witness_len <= 64 * 1024
            or not length
            or total != size + witness_len + length
        ):
            raise ValueError("expected a checksummed Raft transfer at the approved cut")
        witness = stream.read(witness_len)
        prefix = stream.read(10)
        if (
            not witness.startswith(b"AFSE\x02\x00\x02\x00")
            or hashlib.sha256(witness).digest() != pin
            or prefix != b"ANTFLYE\n\x02\x00"
        ):
            raise ValueError("expected a sealed witness and protected Raft transfer")
        if (
            hash_generation(stream, total, prefix=raw + witness + prefix).hexdigest()
            != row["sha256"]
        ):
            raise ValueError("Raft transfer file differs from the approved digest")
    return observed


def _number(value):
    # Only convert the CLI's decimal strings. The inventory parser enforces
    # exact integer types and the u64 range for the programmatic interface.
    return (
        int(value)
        if isinstance(value, str) and value.isascii() and value.isdecimal()
        else value
    )


def collect(checkpoints, profile=None):
    copies = []
    for ref, path, group, index, term, scope, digest, sha256 in checkpoints:
        source = Path(path)
        row = dict(
            ref=ref,
            format=RAFT_TRANSFER_FORMAT,
            path=str(raft_transfer.physical_path(source)),
            group=_number(group),
            index=_number(index),
            term=_number(term),
            transfer_scope=scope,
            digest=digest,
            sha256=sha256,
        )
        if profile is not None:
            row["recovery_profile"] = profile
        copies.append(row)
    document = {"version": 1, "copies": copies}
    inventory(json.dumps(document))
    observed = []
    for root, members in raft_transfer.trees(copies, Path()).items():
        observed.extend(raft_transfer.pin(root, members))
    observed.extend(_pin(row) for row in copies)
    if not current_generations(observed):
        raise ValueError("Raft transfers changed during collection")
    return document


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--checkpoint",
        action="append",
        required=True,
        nargs=8,
        metavar=(
            "REF",
            "PATH",
            "GROUP",
            "INDEX",
            "TERM",
            "TRANSFER_SCOPE",
            "LOGICAL_DIGEST",
            "SHA256",
        ),
        help="repeat for each retained path with independent cut, scope, logical digest and exact file SHA-256",
    )
    parser.add_argument(
        "--recovery-profile",
        help="named transfer keyring profile for every retained copy",
    )
    args = parser.parse_args(argv)
    try:
        document = collect(args.checkpoint, args.recovery_profile)
    except (ValueError, OSError, OverflowError, RuntimeError):
        parser.error("invalid or changed retained Raft transfer inventory")
    json.dump(document, sys.stdout, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
