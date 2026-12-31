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

"""Verify retained standby checkpoints against independent public archives."""

import hashlib
import json
import re
import subprocess
from pathlib import Path
from time import monotonic

from . import operation_control
from .authority import digest_pinned
from .evidence import remaining_seconds, string_set, unique_fields
from .generations import current_generations
from .native import run_command
from .snapshots import snapshot_identities


def _digest(value):
    return isinstance(value, str) and re.fullmatch("[0-9a-f]{64}", value)


def validate_pin(pin):
    if not _digest(pin["antfly_sha256"]) or not string_set(pin["refs"]):
        raise ValueError("expected a pinned Antfly build and nonempty standby roster")

    if "snapshot_scopes" in pin:
        links = pin["snapshot_scopes"]
        if not isinstance(links, dict) or links.keys() != set(pin["refs"]):
            raise ValueError("standby snapshot scopes differ from seed roster")
        for pair in links.values():
            if not isinstance(pair, dict) or pair.keys() != {"checkpoint", "archive"}:
                raise ValueError("expected checkpoint and archive snapshot scopes")
            string_set(list(pair.values()))


def _snapshot_sources(pair, paths, reports, mounts):
    """Bind both verified files to distinct restored snapshots in this scan."""
    sources = {}
    identities = set()
    for role, local in pair.items():
        path = paths[role]
        entry, _, scan = reports[local]
        link = scan.restored_from
        if not link or path not in mounts.observed:
            raise ValueError("standby file missing from restored snapshot scan")
        roots = entry["scope"]["directory_envelope_roots"]
        root = next((Path(r) for r in roots if Path(r) in path.parents), None)
        if root is None or mounts.observed[root][0] != mounts.observed[path][0]:
            raise ValueError("standby file outside its restored snapshot")
        _, audit, _ = reports[link["scope_id"]]
        physical = set(snapshot_identities(audit, link["resource"]))
        if identities.intersection(physical):
            raise ValueError("standby archive shares its checkpoint snapshot")
        identities.update(physical)
        sources[role] = {"local_scope_id": local, **link}
    return sources


def _copies(pin, raw):
    if hashlib.sha256(raw).hexdigest() != pin["sha256"]:
        raise ValueError("standby recovery inventory differs from plan")
    doc = json.loads(raw, object_pairs_hook=unique_fields)
    if (
        not isinstance(doc, dict)
        or doc.keys() != {"version", "copies"}
        or type(doc["version"]) is not int
        or doc["version"] != 1
        or not isinstance(doc["copies"], list)
    ):
        raise ValueError("invalid standby recovery inventory")
    fields = {
        "ref",
        "checkpoint",
        "checkpoint_sha256",
        "archive",
        "archive_sha256",
        "enrollments",
        "pq_verifiers",
    }
    copies = {}
    bindings = {}
    for row in doc["copies"]:
        if (
            not isinstance(row, dict)
            or row.keys() != fields
            or any(
                not isinstance(row[k], str) or not row[k].strip()
                for k in ("checkpoint", "archive", "ref")
            )
            or row["ref"] in copies
            or not _digest(row["checkpoint_sha256"])
            or not _digest(row["archive_sha256"])
            or type(row["enrollments"]) is not int
            or type(row["pq_verifiers"]) is not int
            or row["enrollments"] < 1
            # The historical restore CLI can verify older enrollments. A
            # retirement decision needs a fully enrolled successor seed.
            or row["pq_verifiers"] != row["enrollments"]
        ):
            raise ValueError("invalid or duplicate standby checkpoint")
        # verifier_archive.zig writes AFVER001, the checkpoint digest and
        # its ordered public rows. Physical mirrors may differ in path or
        # provider, but neither digest can change roles, peers or counts.
        checkpoint = row["checkpoint_sha256"]
        archive = row["archive_sha256"]
        for role, digest, peer in (
            ("checkpoint", checkpoint, archive),
            ("archive", archive, checkpoint),
        ):
            binding = (role, peer, row["enrollments"])
            if bindings.setdefault(digest, binding) != binding:
                raise ValueError("conflicting standby checkpoint or archive binding")
        copies[row["ref"]] = row
    if copies.keys() != set(pin["refs"]):
        raise ValueError("standby checkpoint roster differs from plan")
    return copies


def pin_standby_inputs(pin, raw, antfly, register):
    """Only follow inventory paths after checking the plan digest and roster."""
    copies = _copies(pin, raw)
    if antfly is not None:
        register(Path(antfly).absolute())
    base = pin["path"].parent
    for row in copies.values():
        register(base / row["checkpoint"])
        register(base / row["archive"])


def verify_standby(pin, raw, antfly, observe, *, reports=None, mounts=None, admit=None):
    """Run the operator-selected CLI on every retained pair, without repairing it."""
    copies = _copies(pin, raw)
    if antfly is None:
        raise ValueError("standby recovery requires --antfly")
    binary = Path(antfly).absolute()
    seen = set()

    def register(path):
        pins = observe(path)
        identity = pins[-1][1][:2]
        if identity in seen:
            raise ValueError("reused physical standby recovery file")
        seen.add(identity)
        return pins

    def digest(pins):
        # A standalone cold check has no enclosing fleet approval.
        return digest_pinned(pins, deadline=admit() if admit is not None else None)

    # Bind the entire roster before starting any recovery subprocess. A
    # second pair must not silently select a replacement during a long scan.
    executable = register(binary)
    if digest(executable) != pin["antfly_sha256"]:
        raise ValueError("standby executable differs from pin")
    base = pin["path"].parent
    pending = []
    for ref in pin["refs"]:
        row = copies[ref]
        checkpoint = base / row["checkpoint"]
        archive = base / row["archive"]
        links = {}
        if "snapshot_scopes" in pin:
            if reports is None or mounts is None:
                raise ValueError("standby snapshot mounts not verified")
            links["restored_from"] = _snapshot_sources(
                pin["snapshot_scopes"][ref],
                {"checkpoint": checkpoint, "archive": archive},
                reports,
                mounts,
            )
        checkpoint_pins = register(checkpoint)
        archive_pins = register(archive)
        # Authenticate the on-disk checkpoint independently of the CLI's
        # reconstructed output. A repairable seed is not ready for retirement.
        if (
            digest(archive_pins) != row["archive_sha256"]
            or digest(checkpoint_pins) != row["checkpoint_sha256"]
        ):
            raise ValueError("standby recovery file differs from pin")
        pending.append((row, checkpoint_pins, archive_pins, links))

    verified = []
    for row, checkpoint_pins, archive_pins, links in pending:
        ref = row["ref"]
        checkpoint, generation = checkpoint_pins[-1]
        size = generation[2]
        inputs = (*executable, *checkpoint_pins, *archive_pins)
        # A roster scan or prior CLI can outlast the operator's lease.
        # Refresh approval first, then recheck the files after that wait.
        deadline = admit() if admit is not None else None
        if not current_generations(inputs):
            raise ValueError(f"standby inputs changed before verification for {ref}")
        command_deadline = monotonic() + 300
        if deadline is not None:
            command_deadline = min(command_deadline, deadline)
        try:
            # The seven-field receipt has a fixed shape. Bound its pipe
            # independently of archive size and poll the same read lease
            # while waiting for a potentially large cold verification.
            result = run_command(
                [
                    str(executable[-1][0]),
                    "storage",
                    "verify-checkpoint-verifiers",
                    str(checkpoint),
                    str(archive_pins[-1][0]),
                    row["checkpoint_sha256"],
                ],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                deadline=command_deadline,
                memory_bytes=4 << 20,
                report_limit=4096,
                read_check=admit or operation_control.check,
            )
        except TimeoutError as exc:
            raise ValueError(f"standby verification timed out for {ref}") from exc
        remaining_seconds(command_deadline)
        if admit is not None:
            deadline = admit()
        if not current_generations(inputs):
            raise ValueError(f"standby inputs changed during verification for {ref}")
        if deadline is not None:
            remaining_seconds(deadline)
        if result.returncode:
            raise ValueError(f"standby verification failed for {ref}")
        report = json.loads(result.stdout, object_pairs_hook=unique_fields)
        expected = {
            "version": 1,
            "checkpoint_sha256": row["checkpoint_sha256"],
            "output_sha256": row["checkpoint_sha256"],
            "size_bytes": size,
            "enrollments": row["enrollments"],
            "pq_verifiers": row["pq_verifiers"],
            # A recoverable but incomplete checkpoint cannot be activated yet.
            "restored_rows": 0,
        }
        if report != expected or any(
            type(report[k]) is not type(v) for k, v in expected.items()
        ):
            raise ValueError(
                f"standby checkpoint requires repair or differs from inventory for {ref}"
            )
        verified.append(
            {k: v for k, v in row.items() if k not in ("checkpoint", "archive")}
            | {"size_bytes": size}
            | links
        )
    return {
        "status": "verified",
        "antfly_sha256": pin["antfly_sha256"],
        "copy_count": len(verified),
        "copies": verified,
    }
