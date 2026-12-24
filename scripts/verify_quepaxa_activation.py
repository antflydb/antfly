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

"""Check pinned catalog responses before using a QuePaxa cut for archive replay."""

import argparse
import hashlib
import json
import re

from recovery.authority import pin_file, read_bytes
from recovery.evidence import unique_fields
from recovery.quepaxa import Shard, reconcile_activation


def roster(entries):
    result = {}
    for node, root in entries:
        if not re.fullmatch(r"[1-9][0-9]{0,19}", node) or not re.fullmatch(
            r"[a-f0-9]{32}", root
        ):
            raise ValueError("invalid voter or root ID")
        if int(node) in result:
            raise ValueError("duplicate QuePaxa voter")
        result[int(node)] = int.from_bytes(bytes.fromhex(root), "little")
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observations")
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--incarnation", required=True)
    parser.add_argument("--metadata-voters", required=True, nargs="+", type=int)
    parser.add_argument(
        "--shard",
        required=True,
        nargs=3,
        type=int,
        metavar=("GROUP", "APPLICATION", "PREDECESSOR_EPOCH"),
    )
    for role in ("predecessor", "successor"):
        parser.add_argument(
            "--" + role,
            action="append",
            required=True,
            nargs=2,
            metavar=("NODE", "ROOT_ID"),
        )
    args = parser.parse_args(argv)
    try:
        raw = read_bytes(pin_file(args.observations), limit=2 * 1024 * 1024)
        if hashlib.sha256(raw).hexdigest() != args.sha256:
            raise ValueError("catalog observations differ from approved digest")
        if not re.fullmatch("[0-9a-f]{32}", args.incarnation):
            raise ValueError("invalid catalog incarnation")
        cut = reconcile_activation(
            json.loads(raw, object_pairs_hook=unique_fields),
            args.metadata_voters,
            incarnation=args.incarnation,
            shard=Shard(*args.shard),
            predecessor=roster(args.predecessor),
            successor=roster(args.successor),
        )
    except (ValueError, OSError, RecursionError) as exc:
        parser.error(str(exc))
    print(json.dumps(cut, sort_keys=True))


if __name__ == "__main__":
    main()
