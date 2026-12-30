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

"""Evidence contract for migrations within one replication backend.

These are current-writer cases. A released writer has a separate, pinned
capability inventory and must never be inferred from this matrix.
"""

import re
from dataclasses import dataclass, field
from functools import partial

from .key_dependency import valid_nonempty_pin

FOCUS = "encrypted-migration"
TEST = "test_replication_encryption_lifecycle"
MODES = ("document", "relational")
COMMON = frozenset(
    {
        "plaintext",
        "backup",
        "interruption",
        "cancellation",
        "resume",
        "restore",
        "enrollment",
        "rotation",
        "retirement",
        "indexes",
        "artifacts",
        "journals",
        "checkpoints",
        "retained",
        "restart",
    }
)
VOTERS = frozenset({"replacement", "rejoin"})
PRIVATE_VOTERS = VOTERS | {"cancelled_owners"}
STANDBY = frozenset(
    {
        "independent_keys",
        "seed",
        "replay",
        "acknowledgement",
        "promotion",
        "fencing",
        "archives",
    }
)
# Pins belong to engine read handles, not to API response bodies. Each
# of these regressions exercises both modes, revocation and reclamation.
READER_TESTS = {
    "raft": "opaque protected Raft snapshot authenticates the cut and rekeys the cold recipient",
    "quepaxa": "opaque protected QuePaxa encrypted readers survive interrupted learner enrollment",
    "hot_standby": "protected owner-local statement pins across storage.hot_standby replay and promotion",
}
PROOF_TEST = (
    "statement hybrid scale authenticates 4096 placements across a cold checkpoint"
)
# Independent storage checks exercise the same read paths without
# exporting storage identities in a grant or a distributed frontier.
STORAGE_TESTS = (
    "retained graph statement cut owns its physical root until the last fork and rejects a restored alias",
    "retained read client search cohort retains protected storage only with a captured ranked snapshot",
    "capi embedded graph and SQL retain protected physical snapshots across aliases and expiry",
    "raw graph opaque lease retains the actual gate and releases failed ownership allocation",
    "restore owner canceled empty voter fences encrypted posting WAL before release and retries the same receipt",
    "db encrypted posting vector WAL close seals both native and imported sidecars without changing mutation authority",
    "IndexManager encrypted vector WAL idle publication ignores busy and superseded writers",
)
CAPABILITIES = {"raft": VOTERS, "quepaxa": PRIVATE_VOTERS, "hot_standby": STANDBY}
CASES = {
    f"{backend}-{mode}": (backend, mode) for backend in CAPABILITIES for mode in MODES
}
NODES = {
    f"test_encryption_qualification.py::{TEST}[{name}]": pair
    for name, pair in CASES.items()
}


@dataclass
class Evidence:
    backend: str
    mode: str
    observations: dict = field(default_factory=dict, init=False)

    def __post_init__(self):
        if (self.backend, self.mode) not in CASES.values():
            raise ValueError("unsupported encryption qualification case")

    @property
    def required(self):
        return COMMON | CAPABILITIES[self.backend]

    def record(self, step, **observed):
        if step not in self.required or step in self.observations:
            raise ValueError(f"unexpected or duplicate encryption observation {step}")
        if not observed:
            raise ValueError(f"empty encryption observation {step}")
        self.observations[step] = observed

    def report(self):
        if missing := sorted(self.required - self.observations.keys()):
            raise ValueError(f"missing encryption observations {missing}")
        _validate(self.backend, self.mode, self.observations)
        return {
            "version": 1,
            "backend": self.backend,
            "mode": self.mode,
            "observations": self.observations,
        }


def validate(node, report):
    case = Evidence(*NODES[node])
    if not isinstance(report, dict) or not isinstance(report.get("observations"), dict):
        raise ValueError("missing encryption qualification report")
    for step, item in report["observations"].items():
        if not isinstance(item, dict):
            raise ValueError(f"invalid encryption observation {step}")
        case.record(step, **item)
    if type(report.get("version")) is not int or case.report() != report:
        raise ValueError("misattributed encryption qualification report")
    return report


def _positive(value):
    return type(value) is int and 0 < value < 2**64


def _job(value):
    return (
        isinstance(value, str)
        and value.isascii()
        and value.isdecimal()
        and (len(value) <= 20 and value == str(int(value)) and _positive(int(value)))
    )


def _scope(value):
    return (
        isinstance(value, str)
        and bool(re.fullmatch("[0-9a-f]{32}", value))
        and int(value, 16) != 0
    )


def _expect(row, step, **fields):
    values = row[step]
    if values.keys() != fields.keys():
        raise ValueError(f"invalid encryption observation fields for {step}")
    for name, constraint in fields.items():
        actual = values[name]
        valid = (
            constraint(actual)
            if callable(constraint)
            else type(actual) is type(constraint) and actual == constraint
        )
        if not valid:
            raise ValueError(f"invalid encryption observation {step}.{name}")


def _validate(backend, mode, row):
    standby = CAPABILITIES[backend] == STANDBY
    expect = partial(_expect, row)
    expect(
        "plaintext",
        rows=3,
        raw_marker=True,
        **({"metadata_unenrolled": True} if standby else {"stores": 9}),
    )
    expect(
        "backup",
        sha256=valid_nonempty_pin,
        cipher="aes256-gcm",
        wrapping_key_id="archive" if standby else "recovery",
    )
    expect("cancellation", job_id=_job, published_tables=0)
    expect("interruption", job_id=_job, attempt_id=_positive)
    interrupted = row["interruption"]
    expect("resume", job_id=interrupted["job_id"], attempt_id=_positive)
    if interrupted["job_id"] == row["cancellation"]["job_id"] or row["resume"][
        "attempt_id"
    ] < interrupted["attempt_id"] + int(standby):
        raise ValueError("restore attempt does not resume the interrupted job")
    expect(
        "restore",
        rows=3,
        wrong_key_rejected=True,
        encrypted_volume=True,
        **({"metadata_verified": True} if standby else {"stores": _positive}),
    )
    document_index = "recovery_text" if standby else "full_text"
    expect(
        "indexes",
        index_name="by_body" if mode == "relational" else document_index,
        rows=3 if standby else 4,
    )
    if standby:
        _validate_standby(expect, row, mode)
    else:
        _validate_voters(expect, row, mode, backend)


def _validate_voters(expect, row, mode, backend):
    expect("journals", groups=3, voters=3)
    expect(
        "artifacts",
        groups=3,
        kind="graph_dense_sparse" if mode == "document" else "relational_secondary",
    )
    expect("restart", rows=4, voters=3)
    # One session store plus a primary and change journal per shard.
    stores = 1 + 2 * row["journals"]["groups"]
    expect("enrollment", stores=3 * stores, voters=3)
    retained_stores = 0
    if "cancelled_owners" in CAPABILITIES[backend]:
        expect(
            "cancelled_owners",
            plan_blake3=valid_nonempty_pin,
            revision=_positive,
            groups=3,
            assignments=9,
        )
        retained_stores = 2 * row["cancelled_owners"]["groups"]
    expect(
        "rotation",
        stores=3 * stores,
        cancelled_stores=3 * retained_stores,
        predecessor="migration",
        successor="successor",
    )
    expect(
        "retained",
        dependencies=stores + retained_stores,
        key_reference="migration",
        sha256=valid_nonempty_pin,
    )
    expect("checkpoints", groups=3, priming_rows=_positive, sha256=valid_nonempty_pin)
    primed = row["checkpoints"]["priming_rows"]
    if primed % 3 or (backend == "raft" and primed < 6):
        raise ValueError("missing checkpoint priming range")
    expect("retirement", blocked_before_rewrap=_positive, verified_copies=_positive)
    if (
        row["retirement"]["verified_copies"]
        != row["retirement"]["blocked_before_rewrap"]
        or row["retirement"]["verified_copies"] < stores + retained_stores
    ):
        raise ValueError("incomplete checkpoint reconciliation")
    expect(
        "replacement",
        departing=lambda n: type(n) is int and n in (4, 5, 6),
        incoming=7,
        groups=3,
        stores=2 + 4 * row["journals"]["groups"],
        sha256=valid_nonempty_pin,
    )
    expect(
        "rejoin",
        node=row["replacement"]["incoming"],
        rows=_positive,
        missed=3,
        sha256=row["replacement"]["sha256"],
    )
    # The restored four rows, one new mutation per range while the new
    # voter is stopped and the exact checkpoint priming batches.
    extras = row["rejoin"]["rows"] - row["restart"]["rows"] - row["rejoin"]["missed"]
    if extras != primed:
        raise ValueError("rejoin did not verify the complete restored workload")


def _validate_standby(expect, row, mode):
    generation = f"restored-{mode}"
    expect("seed", generation=generation, checkpoint_lsn=_positive, rows=3)
    expect("journals", files=_positive, encrypted_volume=True)
    expect(
        "artifacts",
        metadata_key_id="metadata",
        workflow_key_id="workflow",
        authenticated=True,
    )
    expect(
        "checkpoints",
        generation=generation,
        sha256=valid_nonempty_pin,
        size_bytes=_positive,
    )
    expect(
        "enrollment",
        stores=2,
        cluster_id=_positive,
        shard_id=_positive,
        table_id=_positive,
        timeline_id=_positive,
        epoch=_positive,
    )
    expect(
        "independent_keys",
        primary_scope_id=_scope,
        standby_scope_id=_scope,
        wrong_keys_rejected=True,
    )
    keys = row["independent_keys"]
    if keys["primary_scope_id"] == keys["standby_scope_id"]:
        raise ValueError("standby reused its primary's envelope")
    expect(
        "rotation",
        stores=2,
        predecessor="metadata",
        primary_successor="metadata-primary",
        standby_successor="metadata-standby",
    )
    expect("replay", rows=4, lsn=_positive)
    lsn = row["replay"]["lsn"]
    expect(
        "acknowledgement",
        lsn=lsn,
        sync_mode="remote_apply",
        changed_policy_rejected=True,
    )
    expect("promotion", switch_lsn=lsn + 1, timeline_id=_positive, epoch=_positive)
    if lsn <= row["seed"]["checkpoint_lsn"] or any(
        row["promotion"][key] <= row["enrollment"][key]
        for key in ("timeline_id", "epoch")
    ):
        raise ValueError("standby promotion did not advance the activated seed")
    expect("fencing", primary_id="primary-a", fence_sha256=valid_nonempty_pin)
    expect("restart", durable_lsn=lsn + 1, rows=4, indexed_rows=4)
    expect(
        "archives", generation=generation, sha256=row["checkpoints"]["sha256"], copies=2
    )
    expect("retained", dependencies=_positive, key_reference="metadata")
    if row["retained"]["dependencies"] < row["archives"]["copies"]:
        raise ValueError("standby archive dependencies missing")
    expect(
        "retirement",
        status="retirement_dependency",
        live_stores_rewrapped=2,
        retained_seeds=row["archives"]["copies"],
        omitted_seeds_rejected=True,
    )
