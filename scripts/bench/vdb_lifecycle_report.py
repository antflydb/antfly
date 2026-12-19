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

"""Compare allocation and checkpoint phases separately from foreground timing."""

import argparse
import json
from pathlib import Path

from vdb_compare import check, verified_cap, recovery_evidence, paired_warm_p95
from vdb_control import key
from vdb_retirement import retired
from vdb_scale import arm_args


def metrics(r):
    probe = r["posting_lifecycle"]
    windows = probe["windows"]
    total = r["rows"] - r["initial_rows"]
    check(
        total > 0 and total == r["acknowledged"] and r["drain_outcome"] == "ready",
        "incomplete load",
    )
    check(probe["outcome"] in ("observed", "deadline") and windows, "missing lifecycle")
    target = r["replacement_status"]["dense_replay_target_sequence"]
    covered = None
    for window in windows:
        v = window["after"]
        check(v["target"] == target == v["searchable"], "replacement coverage changed")
        if v["consolidated"] == target:
            if covered is None:
                covered = window["elapsed_s"]
        else:
            covered = None
    retained = None
    settled = None
    if probe["outcome"] == "observed":
        final = windows[-5:]
        check(
            len(final) == 5
            and all(
                x["before"] == x["after"] == final[0]["before"]
                and retired(x["after"], x["files"])
                and x["files"]["segment_sets"] == final[0]["files"]["segment_sets"]
                for x in final
            ),
            "unstable retirement",
        )
        retained = final[-1]["files"]
        settled = final[1]["elapsed_s"]
    elapsed = r["ingestion_s"] + r["catchup_s"]

    def per_row(counts):
        return {
            device: {k: v / total for k, v in stats.items()}
            for device, stats in counts.items()
        }

    return dict(
        convergence_s=elapsed,
        rows_per_s=total / elapsed,
        load_and_drain_per_row=per_row(r["load_and_drain_io"]),
        checkpoint_bytes_per_row=r["checkpoints"]["written_bytes"] / total,
        serving_ms=r["search_ms"],
        write_ms=r["writes_ms"],
        skipped=r["skips"],
        errors=r["errors"],
        recall=r["recall_at_100"],
        observed_coverage_s_from_probe=covered,
        observed_retirement_s_from_probe=settled,
        retirement_delay_s=None if settled is None else settled - covered,
        retained_posting_bytes=retained["posting_bytes"] if retained else None,
        retained_database_bytes=retained["linked_bytes"] if retained else None,
        sampled_peak_bytes=probe["sampled_peak_bytes"],
        probe_per_row=per_row(probe["io"]),
        probe_ms=probe["latency_ms"],
        changed=probe["changed"],
        restart_changes=r["replacement_rankings"]["changed"],
        document_s=r["document_s"],
        verified=r["verified"],
    )


def compare(a, b):
    check(
        a["arm"] == "shipping" and b["arm"] != "shipping",
        "expected control and treatment",
    )
    check(key(a) == key(b) and verified_cap(a) == verified_cap(b), "unmatched runs")
    for r in (a, b):
        check(r["flags"] == arm_args(r["arm"]), "wrong flags")
        check(
            r["audit_mode"] == "vectors"
            and recovery_evidence(r)["vectors"] == r["rows"],
            "missing recovery audit",
        )
    check(
        a["recovery_audit"]["ids_sha256"] == b["recovery_audit"]["ids_sha256"],
        "different recovered IDs",
    )
    return {
        "shipping": metrics(a),
        b["arm"]: metrics(b),
        "warm": {
            k: paired_warm_p95(a[k], b[k], 4)
            for k in ("replacement_warm", "reopened_warm")
        },
    }


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("trials", type=Path, nargs=2)
    print(
        json.dumps(
            compare(
                *(
                    json.loads((d / "summary.json").read_text())
                    for d in p.parse_args().trials
                )
            ),
            indent=2,
            allow_nan=False,
        )
    )
