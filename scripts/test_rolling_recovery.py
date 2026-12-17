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

"""Consistency between rolling recovery evidence and pinned checkpoints."""

from copy import deepcopy

import pytest

from recovery.rolling import digest, require_continuation, rotation_step, voter_rows


ORDER = ["a", "b", "c"]
RECOVERY = {
    "roster": [
        {
            "cluster": "primary",
            "voter": voter,
            "rollout": "rotation-7",
            "scope_id": voter,
            "stores": {voter: "successor"},
        }
        for voter in ORDER
    ],
    "rolling": {
        "primary": {
            "order": ORDER,
            "membership_sha256": digest(ORDER),
            "groups": {"data": {"voters": ORDER, "quorum": 2}},
        }
    },
}


def checkpoint(count, final=False):
    receipts = [digest(voter) for voter in ORDER[:count]]
    reads = digest("verified") if final else None
    report = digest([receipts, reads])
    step = rotation_step(
        "primary",
        RECOVERY["rolling"]["primary"],
        voter_rows(RECOVERY["roster"], observed=False, rolling=True),
        receipts,
        reads,
    )
    return {
        "version": 2,
        "status": "rotation_progress",
        "rotation_sha256": digest(RECOVERY),
        "plan_sha256": digest([RECOVERY, report]),
        "report_sha256": report,
        "voter_key_index": {},
        "retained_dependency": False,
        "clusters": {"primary": step},
    }


@pytest.mark.parametrize("count", [0, 1, 2, 3])
def test_resume_requires_new_pins_for_restarts_and_final_reads(count):
    previous = checkpoint(count)
    current = checkpoint(3, final=True)
    require_continuation(previous, current, RECOVERY)
    for pin in ("report_sha256", "plan_sha256"):
        stale = deepcopy(previous)
        stale[pin] = current[pin]
        with pytest.raises(ValueError, match="rolling checkpoint"):
            require_continuation(stale, current, RECOVERY)


def test_retry_preserves_verified_cut_across_reencoding():
    previous = checkpoint(2)
    current = deepcopy(previous)
    require_continuation(previous, current, RECOVERY)
    current["plan_sha256"] = digest("reformatted plan")
    require_continuation(previous, current, RECOVERY)
    current["report_sha256"] = digest("reformatted voter report")
    require_continuation(previous, current, RECOVERY)
