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

"""Verify direct Raft voter reports against a pinned stage or joint and stable stage pair."""

import argparse
import hashlib
import json

from recovery.authority import pin_file, read_bytes
from recovery.evidence import unique_fields
from recovery.replica_roster import raft_committed_placements, raft_handoff_placements


def _read_pinned(path, digest):
    raw = read_bytes(pin_file(path), limit=2 * 1024 * 1024)
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Raft evidence differs from approved digest")
    return json.loads(raw, object_pairs_hook=unique_fields)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stage", required=True)
    parser.add_argument("--stage-sha256", required=True)
    parser.add_argument("--reports", required=True)
    parser.add_argument("--reports-sha256", required=True)
    args = parser.parse_args(argv)
    try:
        stage = _read_pinned(args.stage, args.stage_sha256)
        reports = _read_pinned(args.reports, args.reports_sha256)
        if isinstance(stage, list):
            result = [
                {"committed_placements": observed}
                for observed in raft_handoff_placements(reports, stage)
            ]
        else:
            result = {"committed_placements": raft_committed_placements(reports, stage)}
    except (ValueError, OSError, RecursionError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
