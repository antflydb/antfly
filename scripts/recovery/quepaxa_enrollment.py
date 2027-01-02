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

"""Optional current-build QuePaxa enrollment on an isolated loopback cluster.

Run with the Zig E2E Python environment and a pinned, multi-role antfly package.
This qualifies plaintext predecessor replacement. Fresh restores, released
writers, encrypted volumes and key retirement have separate evidence.
"""

import argparse
import json
import os
import re
import secrets
import signal
import subprocess
import sys
import tempfile
from contextlib import suppress
from datetime import UTC, datetime
from pathlib import Path

from . import encryption_qualification as migration
from . import local_transport as local
from .envelope_rotation import verify
from .evidence import canonical_json_sha256, data_root_id, unique_fields
from .key_dependency import valid_nonempty_pin
from .quepaxa import Shard, applied_checkpoint, data_directories, data_store_count

FOCUS = "quepaxa-rolling-enrollment"
BENCH = local.ROOT / "zig/bench/consensus"
DRIVER = BENCH / "hosted_catalog_recovery.py"
ROSTER = (103, 104, 105)
EPOCH = 4
STORES = data_store_count(1)
INDEX = {"document": "full-text", "relational": "relational secondary"}
HISTORY = {
    "full": "--repeated-voter-replacement",
    "compacted": "--repeated-compacted-voter-replacement",
}
CASES = {
    f"{name}-{history}": (mode, history)
    for name, (backend, mode) in migration.CASES.items()
    if backend == "quepaxa" and migration.VOTERS <= migration.CAPABILITIES[backend]
    for history in HISTORY
}


def _command(binary, root, mode, history):
    # The driver dispatches 'antfly metadata' and 'antfly data' by basename.
    # Its assertions are part of the evidence. Do not inherit PYTHONOPTIMIZE.
    return [
        sys.executable,
        "-E",
        "-B",
        DRIVER,
        binary,
        "--root",
        root,
        "--metadata-backend",
        "quepaxa",
        "--data-binary",
        binary,
        "--quepaxa-data",
        HISTORY[history],
        "--plaintext-predecessors",
        "--verify-encrypted-replacement",
        binary,
        *(["--relational-replacement"] if mode == "relational" else []),
    ]


def _environment(binary, work):
    env = local.local_environment({"antfly": binary}, ())
    env.update(HOME=str(work), TMPDIR=str(work))
    # The hosted driver removes the local keyrings from the original data
    # voters. It generates independent WAL, projection and primary keys for
    # every incoming voter and rolls the shared transfer key to the donors.
    for kind in ("WAL", "METADATA", "DATA", "PRIMARY", "DATA_SNAPSHOT"):
        path = work / f"{kind}.json"
        with os.fdopen(
            os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
        ) as out:
            json.dump(
                {"active": kind, "keys": [{"id": kind, "key": secrets.token_hex(32)}]},
                out,
            )
        env[f"ANTFLY_QUEPAXA_{kind}_KEYRING"] = str(path)
    env["ANTFLY_QUEPAXA_DATA_SNAPSHOT_SCOPE"] = secrets.token_hex(16)
    return env


def _steps(mode, history):
    # The hosted CLI also emits a generic success message for single-voter
    # drills. Require every transition, including the two-voter cold quorum.
    yield (
        "transfers",
        "Enabled authenticated transfers one voter at a time on the existing plaintext stores",
    )
    if history == "compacted":
        yield (
            "snapshot",
            "Staged a replacement with a native snapshot and compacted consensus history",
        )
    yield (
        "catalog",
        "Recovered the active successor placement on a cold metadata quorum",
    )
    yield (
        "index",
        (
            f"Authenticated {STORES} successor envelopes, queried {INDEX[mode]} indexes, "
            "and checked enrolled stores for both plaintext markers."
        ),
    )
    yield (
        "second",
        "A second replacement survived cold recovery and a stale activation retry",
    )
    yield "quorum", "The two enrolled voters cold-recovered without any original voter"
    yield (
        "roster",
        (
            f"All three enrolled voters cold-recovered and authenticated {len(ROSTER) * STORES} storage envelopes"
        ),
    )
    yield (
        "write",
        "A cold successor quorum recovered the original receipt and committed a new write.",
    )


def _check_steps(lines, mode, history, status):
    expected = list(_steps(mode, history))
    known = {msg for pair in CASES.values() for _, msg in _steps(*pair)}
    seen = 0
    location = None
    error = None
    for line in lines:
        text = line.rstrip("\r\n")
        # Retain only source coordinates and exception types. The assertion
        # itself can include private material from a generated deployment.
        if not error and (
            frame := re.match(
                r'  File ".*/(hosted_(?:agent|catalog)_recovery\.py)", line ([0-9]+)',
                text,
            )
        ):
            location = f"{frame[1]}:{frame[2]}"
        if not error and (exc := re.match(r"([A-Za-z]{1,40}Error)(?::|$)", text)):
            error = exc[1]
        if text in known:
            if seen == len(expected) or text != expected[seen][1]:
                raise ValueError("unexpected QuePaxa enrollment transition")
            seen += 1
    if status or seen != len(expected):
        stage = expected[seen - 1][0] if seen else "startup"
        detail = ", ".join(item for item in (location, error) if item)
        raise ValueError(
            f"QuePaxa enrollment stopped at {stage} (exit {status}) {detail}".rstrip()
        )


def _run(binary, work, root, mode, history):
    # Bound memory and discard diagnostics. The driver may include fixture
    # values, log excerpts and generated credentials in assertion failures.
    with tempfile.TemporaryFile(mode="w+t", dir=work, errors="replace") as output:
        with subprocess.Popen(
            _command(binary, root, mode, history),
            stdin=subprocess.DEVNULL,
            stdout=output,
            stderr=subprocess.STDOUT,
            cwd=work,
            env=_environment(binary, work),
            start_new_session=True,
        ) as process:
            try:
                status = process.wait(timeout=900)
            except BaseException:
                with suppress(ProcessLookupError):
                    os.killpg(process.pid, signal.SIGKILL)
                raise
        output.seek(0)
        _check_steps(output, mode, history, status)


def _read(path):
    return json.loads(path.read_bytes(), object_pairs_hook=unique_fields)


def _active_stores(binary, root):
    """Recheck the stopped, fully enrolled roster independently of the log."""
    incarnations = {
        _read(root / str(n) / "profile.json")["incarnation"] for n in (1, 2, 3)
    }
    if len(incarnations) != 1:
        raise ValueError("different catalog incarnations")
    incarnation = incarnations.pop().encode().hex()
    shard = None
    roots = set()
    keys = set()
    stores = {}
    for voter in ROSTER:
        replica = root / f"data-{voter}" / "data/replicas"
        identity = data_root_id(
            (replica / "root_identity.checkpoint").read_bytes()
        ).hex()
        if identity in roots:
            raise ValueError("reused replacement root")
        roots.add(identity)
        (marker,) = replica.glob("group-*/table-directory-key.enrolled")
        group = int(marker.parent.name.removeprefix("group-"))
        wal = replica / Shard.wal_path(group, voter, EPOCH)
        application, index = applied_checkpoint(
            (wal.parent / "quepaxa-applied.v1").read_bytes(), group
        )
        current = Shard(group, application, EPOCH)
        if not index or (shard and shard != current):
            raise ValueError("inconsistent recovered QuePaxa shard")
        shard = current
        for slot in data_directories(voter, incarnation, identity, [shard]):
            ring = root / f"replacement-{voter}-{slot.role}.json"
            active = _read(ring)["active"]
            keys.add(active)
            path = replica / slot.path
            row = verify(binary, path, slot.owner, ring, (active,))
            if row["sha256"] != local.fingerprint(path / "directory.key")[1]:
                raise ValueError("recovered envelope changed")
            stores[row["store_id"]] = [voter, slot.role, slot.owner, row["sha256"]]
    if len(keys) != 3 * len(ROSTER) or len(stores) != STORES * len(ROSTER):
        raise ValueError("incomplete independent QuePaxa stores")
    return canonical_json_sha256(stores)


def _observations(mode, history, pin):
    return {
        "backend": "quepaxa",
        "mode": mode,
        "history": history,
        "plaintext_predecessors": 3,
        "rolling_transfer_enrollment": True,
        "cold_quorum_without_predecessors": 2,
        "cold_roster": list(ROSTER),
        "epoch": EPOCH,
        "index": INDEX[mode],
        "receipt_replay_and_conflict": True,
        "post_cutover_write": True,
        "authenticated_stores": STORES * len(ROSTER),
        "active_store_inventory_sha256": pin,
    }


def validate(case, record):
    if case not in CASES or not isinstance(record, dict):
        raise ValueError("unknown QuePaxa enrollment case")
    pin = record.get("active_store_inventory_sha256")
    if not valid_nonempty_pin(pin) or canonical_json_sha256(
        record
    ) != canonical_json_sha256(_observations(*CASES[case], pin)):
        raise ValueError("invalid QuePaxa enrollment evidence")
    return record


def validate_enrollments(records, *, selection=None):
    """Each private cluster must recover its own fresh successor stores."""
    expected = CASES.keys() if selection is None else set(selection)
    if (
        not expected
        or not expected <= CASES.keys()
        or not isinstance(records, dict)
        or records.keys() != expected
    ):
        raise ValueError("incomplete QuePaxa enrollment evidence")
    # The voter IDs, epoch and roles deliberately repeat. The inventory binds
    # random store IDs and envelope bytes under freshly generated voter keys.
    seen = set()
    for case, record in records.items():
        pin = validate(case, record)["active_store_inventory_sha256"]
        if pin in seen:
            raise ValueError(f"reused QuePaxa enrollment inventory for {case}")
        seen.add(pin)
    return records


def packaged_executable(binary):
    """The enrollment driver selects CLI subcommands by the resolved name."""
    binary = binary.resolve(strict=True)
    if (
        binary.name != "antfly"
        or not binary.is_file()
        or not os.access(binary, os.X_OK)
    ):
        raise ValueError("expected a packaged antfly executable")
    return binary


def qualify(binary, sha256, selected=None):
    cases = list(CASES) if selected is None else list(selected)
    if not cases or len(set(cases)) != len(cases) or set(cases) - CASES.keys():
        raise ValueError("missing, duplicate or unknown QuePaxa enrollment case")
    binary = packaged_executable(binary)
    tools = {"antfly": binary, "hosted_catalog_recovery": DRIVER}
    builds = {name: local.fingerprint(path) for name, path in tools.items()}
    if not valid_nonempty_pin(sha256) or builds["antfly"][1] != sha256:
        raise ValueError("antfly package digest mismatch")
    started = datetime.now(UTC)
    # Packaged fixtures can run in a checkout with no previous Zig builds.
    local.OUT.mkdir(parents=True, exist_ok=True)
    records = {}
    for case in cases:
        mode, history = CASES[case]
        with tempfile.TemporaryDirectory(
            prefix="qp-enroll-", dir=local.OUT
        ) as directory:
            work = Path(directory)
            root = work / "cluster"
            try:
                _run(binary, work, root, mode, history)
            except ValueError as exc:
                raise ValueError(f"{case} {exc}") from None
            pin = _active_stores(binary, root)
            records[case] = _observations(mode, history, pin)
    validate_enrollments(records, selection=cases)
    return local.report_run(
        FOCUS,
        tools,
        builds,
        started,
        cases,
        {"complete": set(cases) == CASES.keys(), "quepaxa_enrollment": records},
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument(
        "--sha256", required=True, help="Trusted SHA-256 of the antfly executable"
    )
    parser.add_argument(
        "--case",
        action="append",
        choices=sorted(CASES),
        help="Repeat to select a subset",
    )
    args = parser.parse_args()
    try:
        report = qualify(args.binary, args.sha256, args.case)
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        # Do not propagate the driver's command, payload or keyring paths.
        parser.error(str(exc) if type(exc) is ValueError else type(exc).__name__)
    print(json.dumps(report, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
