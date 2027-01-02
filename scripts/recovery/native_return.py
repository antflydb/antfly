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

"""Independent operator plan pins for protected QuePaxa to Raft returns."""

import hashlib
import json
import os
import re
import stat
from pathlib import Path

from .authority import pin_file, read_bytes
from .evidence import file_generation, pin_inventory_file, unique_fields
from .generations import current_generations, root_generation
from .key_dependency import (
    NATIVE_RETURN_BUNDLE_FORMAT,
    valid_nonempty_pin,
    validate_return_pin,
)
from .native import generation_digest

_NUMBERS = ("source_group", "source_epoch", "source_application", "cut", "target_group")
_INCARNATIONS = ("source_incarnation", "target_incarnation")
_DIGESTS = ("prefix_hash", "snapshot_sha256", "receipts_sha256")
_ROSTERS = ("source_voters", "target_voters")
_MAX_U64 = (1 << 64) - 1


def _positive(value, limit=_MAX_U64):
    return type(value) is int and 0 < value <= limit


def _fixed_bytes(value):
    # Zig's fixed byte arrays may also appear as JSON strings.
    if isinstance(value, str):
        raw = value.encode("utf-8")
    elif isinstance(value, list) and all(
        type(n) is int and 0 <= n <= 255 for n in value
    ):
        raw = bytes(value)
    else:
        raise ValueError("invalid native return bytes")
    if len(raw) != 32:
        raise ValueError("invalid native return byte count")
    return raw


def normalize_plan(raw):
    """Validate a protected ReturnPlan and put all byte identities in hex."""
    if not isinstance(raw, dict) or set(raw) != {
        *_NUMBERS,
        *_INCARNATIONS,
        *_DIGESTS,
        *_ROSTERS,
        "migration",
        "image_source",
        "identified_rows",
        "protected_native",
        "capture_pin",
        "scoped_outcomes_sha256",
    }:
        raise ValueError("invalid protected return plan fields")
    plan = dict(raw)
    if (
        plan["identified_rows"] is not True
        or plan["protected_native"] is not True
        or not _positive(plan["migration"], (1 << 128) - 1)
        or not _positive(plan["image_source"])
        or not all(_positive(plan[key]) for key in _NUMBERS)
        or plan["source_group"] != plan["target_group"]
        or plan["source_epoch"] == _MAX_U64
        or not 1 < plan["cut"] < _MAX_U64
    ):
        raise ValueError("invalid protected return plan")
    for key in _ROSTERS:
        roster = plan[key]
        if (
            not isinstance(roster, list)
            or not 1 <= len(roster) <= 255
            or not all(_positive(member) for member in roster)
            or len(set(roster)) != len(roster)
        ):
            raise ValueError("invalid return voter roster")
    if not set(plan["source_voters"]).isdisjoint(plan["target_voters"]):
        raise ValueError("native return source and target voters must be disjoint")
    if plan["image_source"] not in plan["source_voters"] or plan[
        "target_voters"
    ] != sorted(plan["target_voters"]):
        raise ValueError("invalid return voter assignment")
    for key in _INCARNATIONS:
        incarnation = _fixed_bytes(plan[key]).decode("ascii")
        if not re.fullmatch("[0-9a-f]{32}", incarnation) or incarnation == "0" * 32:
            raise ValueError("invalid return incarnation")
        plan[key] = incarnation
    if plan["source_incarnation"] == plan["target_incarnation"]:
        raise ValueError("return requires a fresh incarnation")
    for key in (*_DIGESTS, "capture_pin", "scoped_outcomes_sha256"):
        value = plan[key]
        if key == "scoped_outcomes_sha256" and value is None:
            continue
        if not valid_nonempty_pin(value):
            value = _fixed_bytes(value).hex()
            if not valid_nonempty_pin(value):
                raise ValueError("missing protected return identity")
        plan[key] = value
    return plan


def plan_digest(plan):
    """Match handoff.ReturnPlan.digest, including the ordered voter rosters."""
    plan = normalize_plan(plan)
    sha = hashlib.sha256()
    # Only durable requests are imported. The source also commits to the
    # outcomes of any slot-bound and windowed requests outside that set.
    scoped = plan["scoped_outcomes_sha256"]
    if scoped is None:
        sha.update(b"Antfly opaque replay v1")
    else:
        sha.update(b"Antfly opaque replay with scoped outcomes v1")
        sha.update(bytes.fromhex(scoped))
    sha.update(b"Antfly QuePaxa to Raft cold handoff v4")
    sha.update(plan["image_source"].to_bytes(8, "little"))
    sha.update(plan["migration"].to_bytes(16, "little"))
    for key in _NUMBERS:
        sha.update(plan[key].to_bytes(8, "little"))
    for key in _INCARNATIONS:
        sha.update(plan[key].encode("ascii"))
    for key in _DIGESTS:
        sha.update(bytes.fromhex(plan[key]))
    for key in _ROSTERS:
        sha.update(bytes([len(plan[key])]))
        for member in plan[key]:
            sha.update(member.to_bytes(8, "little"))
    sha.update(bytes.fromhex(plan["capture_pin"]))
    return sha.hexdigest()


def source_binding(plan):
    """One source history must not attest two different return plans."""
    plan = normalize_plan(plan)
    return (
        "native_return",
        plan["source_group"],
        plan["source_incarnation"],
        plan["source_epoch"],
    ), plan_digest(plan)


def receipt_binding(digest, group, cut, receipts):
    """Donors, sealed bundles and every returned checkpoint share one receipt set."""
    return ("native_return_receipts", digest), (group, cut, receipts)


def approved_return(path, group, authorized):
    """Require one independently pinned operator approval for this group."""
    if not _positive(group) or not valid_nonempty_pin(authorized):
        raise ValueError("invalid native return approval pin")
    data = read_bytes(pin_file(path), limit=1024 * 1024)
    entries = json.loads(data.decode("utf-8"), object_pairs_hook=unique_fields)
    if not isinstance(entries, list) or not entries:
        raise ValueError("invalid native return approval list")
    plans = {}
    for entry in entries:
        if not isinstance(entry, dict) or set(entry) != {"plan", "authorized"}:
            raise ValueError("invalid native return approval")
        plan = normalize_plan(entry["plan"])
        target = plan["target_group"]
        if target in plans or plan_digest(plan) != entry["authorized"]:
            raise ValueError("conflicting native return approval")
        plans[target] = plan
    if group not in plans or plan_digest(plans[group]) != authorized:
        raise ValueError("missing independently approved return")
    return plans[group]


RETURN_FILES = frozenset({"return.json", "snapshot.bin", "snapshot-manifest.bin"})
RETURN_FIELDS = (
    "group",
    "index",
    "source_epoch",
    "transfer_scope",
    "image_sha256",
    "plan_sha256",
    "receipts_sha256",
)


def require_return_coverage(generations, approved):
    """A nearby envelope cannot stand in for a separately retained return."""
    for path in generations:
        if path.name not in RETURN_FILES or path.parent in approved:
            continue
        # A lone name such as snapshot.bin is not specific to a return.
        if any(
            path.with_name(name) in generations for name in RETURN_FILES - {path.name}
        ):
            raise ValueError("unlisted native return transfer")


def validate_members(files, digest):
    if not isinstance(files, dict) or files.keys() != RETURN_FILES:
        raise ValueError("incomplete native return bundle")
    for member in files.values():
        if (
            not isinstance(member, dict)
            or set(member) != {"size_bytes", "sha256"}
            or not _positive(member["size_bytes"])
            or not valid_nonempty_pin(member["sha256"])
        ):
            raise ValueError("invalid native return member")
    if generation_digest(files) != digest:
        raise ValueError("native return bundle digest mismatch")


def approved_identity(plan):
    """A transfer captures the last data entry before the terminal seal."""
    return {
        "group": plan["target_group"],
        "index": plan["cut"] - 1,
        "source_epoch": plan["source_epoch"],
        "image_sha256": plan["snapshot_sha256"],
        "plan_sha256": plan_digest(plan),
        "receipts_sha256": plan["receipts_sha256"],
    }


def validate_inventory_item(item):
    required = {"ref", "format", "path", "sha256", "files", "plan", *RETURN_FIELDS}
    if (
        item.keys() - {"recovery_profile"} != required
        or item["format"] != NATIVE_RETURN_BUNDLE_FORMAT
    ):
        raise ValueError("invalid native return inventory fields")
    validate_return_pin(item)
    plan = normalize_plan(item["plan"])
    if plan != item["plan"] or any(
        item[key] != value for key, value in approved_identity(plan).items()
    ):
        raise ValueError("native return identity differs from approved plan")
    validate_members(item["files"], item["sha256"])


def _check_member(path, info):
    if (
        not stat.S_ISREG(info.st_mode)
        or os.fsdecode(os.path.basename(path)) not in RETURN_FILES
        or info.st_size <= 0
    ):
        raise ValueError("unexpected native return member")


def pin_bundle(path, max_bytes=None):
    """Hash every file in a stable, bounded three-file generation."""
    path = Path(os.path.abspath(path))
    if path.resolve(strict=True) != path:
        raise ValueError("expected physical native return directory")
    members = {}

    def record(name, info):
        members[Path(os.fsdecode(name))] = info

    generation = root_generation(
        path,
        _MAX_U64 if max_bytes is None else max_bytes,
        len(RETURN_FILES),
        visit_file=record,
        check_member=_check_member,
    )
    if members.keys() != {path / name for name in RETURN_FILES}:
        raise ValueError("incomplete native return bundle")
    files = {}
    for member, info in members.items():
        _, digest = pin_inventory_file(member, file_generation(info), {})
        files[member.name] = {"size_bytes": info.st_size, "sha256": digest}
    pin = (path, generation)
    if not current_generations([pin]):
        raise ValueError("native return bundle changed during inventory")
    return files, pin
