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

"""Preflight sparse VM disk files and their enclosing image stores on the host."""

import argparse
from collections import defaultdict
from pathlib import Path
import shutil

GIB = 1 << 30


def check(disks, reserve, free=lambda p: shutil.disk_usage(p).free):
    """Each disk is (file, enclosing filesystems, copy-on-write exposure)."""
    if reserve <= 0 or not disks:
        raise ValueError("expected disks and a positive free-space reserve")
    growth = defaultdict(int)
    available = {}
    seen = set()
    for path, outer, cloned in disks:
        path = path.resolve(strict=True)
        stat = path.stat()
        identity = stat.st_dev, stat.st_ino
        if identity in seen or not path.is_file() or not stat.st_size:
            raise ValueError(f"duplicate or invalid disk {path}")
        seen.add(identity)
        remaining = (
            stat.st_size if cloned else max(0, stat.st_size - stat.st_blocks * 512)
        )
        layers = set()
        for root in (path.parent, *outer):
            root = root.resolve(strict=True)
            device = root.stat().st_dev
            if device in layers:
                continue
            layers.add(device)
            growth[device] += remaining
            space = free(root)
            if device not in available or space < available[device][0]:
                available[device] = space, root
    failed = False
    for dev, size in growth.items():
        space, root = available[dev]
        print(
            f"{root} free={space / GIB:.2f} GiB growth={size / GIB:.2f} GiB residual={(space - size) / GIB:.2f} GiB"
        )
        failed |= space < size + reserve
    if failed:
        raise ValueError("insufficient host headroom for sparse disk growth")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("disk", "clone"):
        parser.add_argument(
            "--" + name,
            nargs="+",
            action="append",
            default=[],
            type=Path,
            help="disk file followed by any enclosing image store directories",
        )
    parser.add_argument("--reserve-gib", required=True, type=int)
    args = parser.parse_args()
    try:
        check(
            [
                (file, dirs, flag)
                for flag, entries in ((False, args.disk), (True, args.clone))
                for file, *dirs in entries
            ],
            args.reserve_gib * GIB,
        )
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
