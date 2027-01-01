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

"""Run a local drill using only the kubeconfig issued by the named kind cluster."""

import argparse
import json
import re
import shlex
import subprocess
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID

from recovery.archives import (
    PLAIN_AFE_PAYLOADS,
    lite_probe_digest,
    require_restore_envelope,
    valid_archive_size,
    valid_lite_recovery,
    valid_lite_restore,
)
from recovery.authority import PinnedInventory
from recovery.envelope_rotation import rewrap_command, verification_command
from recovery.generations import current_generations
from recovery.evidence import (
    audit_interval,
    audit_timestamp,
    canonical_json_sha256,
    fresh_observation,
    string_set,
    unique_fields,
)
from recovery.key_dependency import (
    EnvelopeDependency,
    archive_ciphers,
    valid_nonempty_pin,
)
from recovery.index_controls import WAL_CONTROLS
from recovery.kind_receipts import (
    DataProgress,
    auth_receipt,
    checked_controls,
    data_groups,
    drill_identities,
    verify_receipts,
    verify_data_placement,
)
from recovery.native import validate_directory_control
from recovery.kind_wal import initial_wal_digest


# Local synthetic fixtures only. Each sealed copy has a 12-byte nonce and 16-byte tag.
VOLUME_LIMIT = 128 * 1024 * 1024
VOLUME_OVERHEAD = 28


def delete_resource(run, kube, kind, name, uid):
    """Delete only the inspected object, never a replacement with the same name."""
    resource = {"pods": "pod", "persistentvolumeclaims": "pvc"}[kind]
    namespace = kube[kube.index("-n") + 1]
    if not uid or not all(
        re.fullmatch("[a-z0-9][-a-z0-9]*", part) for part in (namespace, name)
    ):
        raise ValueError("invalid deletion target")
    path = f"/api/v1/namespaces/{namespace}/{kind}/{name}"
    run(
        kube + ["delete", "--raw", path, "-f", "-"],
        dict(apiVersion="v1", kind="DeleteOptions", preconditions=dict(uid=uid)),
    )
    deadline = time.monotonic() + 75
    while True:
        raw = run(kube + ["get", resource, name, "--ignore-not-found", "-o", "json"])
        if not raw.strip():
            return
        if json.loads(raw)["metadata"]["uid"] != uid or time.monotonic() >= deadline:
            raise RuntimeError(f"unexpected {resource} during deletion")
        time.sleep(0.25)


def _logged_control_function(cli):
    """Emit each native control receipt immediately after its directory receipt."""
    lines = [
        "verify_logged_controls() {",
        'test -d "$1/wal"',
        'test ! -L "$1/wal"',
        'test -r "$1/wal"',
        'test -x "$1/wal"',
    ]
    for suffix, spec in [
        ("wal.protection", ("wal_protection", 64)),
        *[(f"wal/{name}", spec) for name, spec in WAL_CONTROLS.items()],
    ]:
        source = f'"$1/{suffix}"'
        lines.append(f"test ! -L {source}")
        if spec is None:
            lines.append(f"test ! -e {source}")
            continue
        kind, _ = spec
        optional = kind not in ("wal_protection", "wal_current")
        if optional:
            lines.append(f"if test -e {source}; then")
        lines.append(f"test -f {source}")
        lines.append(
            f'{shlex.quote(str(cli))} storage verify-directory-manifest {source} "$1/directory.key" "$2" "$3" {shlex.quote(kind)} 0 0'
        )
        if optional:
            lines.append("fi")
    lines.append("}")
    return "\n".join(lines)


def rotation_scripts(cli, targets, *, wal_pins=None):
    """Exercise a process boundary after the first durable envelope change.

    Preserve the entire predecessor inventory separately. The replacement
    pod can resume after any additional prefix, including publication
    of an envelope before the command returns its receipt.
    """
    if not targets:
        raise ValueError("empty rotation")
    prepare = ["set -eu", _logged_control_function(cli)]
    guard = []
    if wal_pins is not None:
        guard = ["kind_check_pins"]
        prepare.extend([wal_pins.stopped_guard(targets), *guard])
    elif any(role == "wal" and path.startswith("group-") for role, path, _ in targets):
        raise ValueError("missing kind data WAL pins")
    preflight = prepare.copy()
    resume = []
    for i, (role, suffix, owner) in enumerate(targets):
        path = "/disk/replicas/" + suffix
        before, after = "/old/" + role, "/current/" + role
        old = shlex.join(map(str, verification_command(cli, path, owner, before)))
        new = shlex.join(map(str, verification_command(cli, path, owner, after)))
        rewrap = (
            shlex.join(rewrap_command(cli, path, owner, before, after)) + " >/dev/null"
        )
        # Every store in the kind fixtures is logged. Every script must
        # authenticate the active control set under the ring it actually used.
        before_check = shlex.join(["verify_logged_controls", path, owner, before])
        after_check = shlex.join(["verify_logged_controls", path, owner, after])
        prepare.extend([old, before_check])
        if i == 0:
            first = [rewrap, after_check + " >/dev/null"]
        for ring in (before, after):
            check = shlex.join(["test", "-s", ring])
            preflight.append(check)
            prepare.append(check)
        rejected = [
            'test "$?" -eq 1',
            # Debug builds may print a trace before the CLI diagnostic.
            # An earlier line cannot establish why the process exited.
            """case "${rejection##*'\n'}" in """
            "'antfly storage: '*' (error.Unavailable)') ;; *) exit 43 ;; esac",
        ]
        # Authenticate every store before resuming any write. Repeat the
        # check at the write boundary, since the pod may resume mid-roster.
        preflight.extend(
            [
                f"if rejection=$({old} 2>&1); then",
                before_check + " >/dev/null",
                "else",
                *rejected,
                f"{new} >/dev/null",
                after_check + " >/dev/null",
                "fi",
            ]
        )
        # Never treat a missing keyring, an I/O error or a damaged
        # envelope as evidence that the operation already finished.
        resume.extend(
            [
                f"if rejection=$({old} 2>&1); then",
                before_check + " >/dev/null",
                *guard,
                rewrap,
                "else",
                *rejected,
                "fi",
            ]
        )
        resume.extend(
            [
                f"if rejection=$({old} 2>&1); then exit 42; else",
                *rejected,
                "fi",
                new,
                after_check,
            ]
        )
    # The first write runs in a different pod from the original inventory.
    # It must independently check the old roster on its own mounts.
    return (
        "\n".join([*prepare, *guard]),
        "\n".join([*prepare, *guard, *first, *guard]),
        "\n".join([*preflight, *guard, *resume, *guard]),
    )


def rotation_inventory(log, node, targets, generation, *, checkpoint=False):
    """Check receipt bindings before discarding the pod that emitted them."""
    reports = []
    for line in log.splitlines():
        if not line.startswith("{"):
            continue
        row = json.loads(line, object_pairs_hook=unique_fields)
        if not isinstance(row, dict) or ("wal_controls" in row) != checkpoint:
            raise ValueError("unexpected rotation control encoding")
        if row.get("format") != "directory_manifest_artifact":
            reports.append(row)
            continue
        if checkpoint or not reports:
            raise ValueError("unexpected rotation control")
        directory = reports[-1]
        controls = directory.setdefault("wal_controls", {})
        kind, pin = row.get("kind"), row.get("sha256")
        if (
            not isinstance(kind, str)
            or not isinstance(controls, dict)
            or kind in controls
        ):
            raise ValueError("invalid rotation control")
        validate_directory_control(row, kind, pin, directory.get("sha256"))
        controls[kind] = pin
    if not targets or len(reports) != len(targets):
        raise ValueError("missing rotation reports")
    seen = set()
    for (role, path, owner), row in zip(targets, reports, strict=True):
        dependency = EnvelopeDependency.directory_receipt(row, owner=owner, path=path)
        if (
            dependency.key_reference != f"{node}-{role}-{generation}"
            or row["store_id"] in seen
        ):
            raise ValueError("invalid directory rotation receipt")
        checked_controls(row.get("wal_controls"))
        seen.add(row["store_id"])
    return reports


def rotation_evidence(before_log, after_log, node, targets, *, checkpoint=False):
    """Match independent pod logs to the expected key and owner."""
    original = rotation_inventory(before_log, node, targets, 1, checkpoint=checkpoint)
    replacement = rotation_inventory(after_log, node, targets, 2)
    result = []
    for (role, path, owner), old, new in zip(
        targets, original, replacement, strict=True
    ):
        if old["wal_controls"] != new["wal_controls"]:
            raise ValueError("directory rotation changed WAL controls")
        EnvelopeDependency.directory_rotation(
            old,
            new,
            owner=owner,
            path=path,
            predecessor=f"{node}-{role}-1",
            successor=f"{node}-{role}-2",
        )
        result.append(
            dict(
                voter=node,
                store=path,
                store_id=new["store_id"],
                index_format=new["index_format"],
                required_wal_cipher=new["required_wal_cipher"],
                envelope_sha256=new["sha256"],
                envelope_cipher=new["envelope_cipher"],
                wrapping_key_id=new["wrapping_key_id"],
                old_key_rejected=True,
                wal_controls=new["wal_controls"],
                key_dependency=new["key_dependency"],
            )
        )
    return result


def control_digest(rows, voter):
    return canonical_json_sha256(
        {row["store"]: row["wal_controls"] for row in rows if row["voter"] == voter}
    )


def rotation_receipt_digest(rows, restart, binary):
    """Commit each observed successor to the checkpoint that produced it."""
    # Record order is incidental. Include all fields of every store receipt
    # so swapping two envelope pins cannot preserve a voter's commitment.
    stores = sorted(
        (row for row in rows if row["voter"] == restart["voter"]),
        key=lambda row: row["store"],
    )
    return canonical_json_sha256(
        [
            "antfly/kind-rotation-receipts/v1",
            binary,
            {k: v for k, v in restart.items() if k != "rotation_receipts_sha256"},
            stores,
        ]
    )


# Each worker exits at exactly one durable boundary. Preserve the order
# in the report so offline replay can distinguish a full restart drill.
ROTATION_STOPS = (
    ("checkpointed", 69),
    ("pinned", 70),
    ("deleted", 71),
    ("rewrapped", 73),
    ("interruption_removed", 74),
    ("created", 72),
)


def verify_restarts(report, voters):
    """Bind every interrupted rotation to the subsequent fleet observation."""
    restarts = report.get("rotation_restarts", [])
    checks = report.get("rolling_checks", [])
    if len(restarts) != len(voters) or len(checks) != len(voters):
        raise ValueError("incomplete restart inventory")
    rows = report["rotations"] + report.get("catalog_rotations", [])
    pods = set()
    bindings = set()
    claims = {}
    stores = {row["store_id"] for row in rows}
    envelopes = {row["envelope_sha256"] for row in rows}
    owners = set()
    for restart, check in zip(restarts, checks, strict=True):
        voter = restart["voter"]
        if (
            type(voter) is not int
            or voter not in voters
            or voter in claims
            or type(check["voter"]) is not int
            or voter != check["voter"]
        ):
            raise ValueError("unexpected restarted voter")
        claim = restart["pvc_uid"]
        if not isinstance(claim, str) or not claim or claim in claims.values():
            raise ValueError("invalid restart PVC inventory")
        claims[voter] = claim
        auth = restart.get("auth", {})
        owner = auth.get("key_dependency", {}).get("member")
        if (
            auth_receipt(voter, owner, auth) != auth
            or owner in owners
            or auth["store_id"] in stores
            or auth["sha256"] in envelopes
        ):
            raise ValueError("duplicate or invalid kind auth enrollment")
        owners.add(owner)
        stores.add(auth["store_id"])
        envelopes.add(auth["sha256"])
        if restart.get("worker_stops") != [name for name, _ in ROTATION_STOPS]:
            raise ValueError("incomplete rotation worker stops")
        binding = restart.get("checkpoint_sha256")
        if not valid_nonempty_pin(binding) or binding in bindings:
            raise ValueError("invalid rotation checkpoint binding")
        bindings.add(binding)
        if restart.get("wal_controls_sha256") != control_digest(rows, voter):
            raise ValueError("rotation WAL control inventory changed")
        if restart.get("rotation_receipts_sha256") != rotation_receipt_digest(
            rows, restart, report["binary_sha256"]
        ):
            raise ValueError("rotation receipts differ from restart checkpoint")
        for field in ("inventory_pod_uid", "interrupted_pod_uid", "resumed_pod_uid"):
            uid = restart[field]
            if not isinstance(uid, str) or not uid or uid in pods:
                raise ValueError("invalid restart pod UID")
            pods.add(uid)
    # JSON serialization converts the integer voter keys to strings.
    expected = {str(k): v for k, v in claims.items()}
    for check in checks:
        observed = check["pvc_uids"]
        if (
            len(observed) != len(expected)
            or {str(k): v for k, v in observed.items()} != expected
        ):
            raise ValueError("restart PVC inventory changed")
    return claims


def binary_digest(value):
    if not valid_nonempty_pin(value):
        raise ValueError("expected a lowercase SHA-256 digest of nonempty input")
    return value


def pinned_rotation_script(cli, binary, script):
    """Check the CLI in each init container before it can touch a store."""
    # A preloaded image tag can resolve to different builds on different
    # nodes. Some init pods deliberately exit before a voter ever starts.
    return "\n".join(
        [
            f"observed=$(sha256sum {shlex.quote(cli)}) || exit 44",
            'test "${observed%% *}" = ' + binary_digest(binary) + " || exit 44",
            script,
        ]
    )


def _count(row, field, expected):
    if type(row.get(field)) is not int or row[field] != expected:
        raise ValueError(f"unexpected kind {field}")


LITE_REJECTIONS = {
    "old_key_on_successor": "Unavailable",
    "new_key_on_original": "Unavailable",
    "wrong_rekey_pin": "BackupArtifactIntegrityMismatch",
    "unsupported_rekey_cipher": "UnsupportedBackupEncryption",
    "stale_restore_pin": "SourceFileChanged",
    "torn_successor": "EndOfStream",
    "archive_key_on_destination": "Unavailable",
    "no_destination_key": "LiteFileKeyRequired",
}
_LITE_TIMINGS = (
    "rekey_to_verified_archive_seconds",
    "rekey_to_verified_restore_seconds",
)


# A drill only verifies evidence emitted by its own scenario. In particular,
# a catalog restart cannot qualify a data disk or a retained volume archive.
_FLEET = {
    "rolling_checks",
    "rotation_restarts",
    "offline_writes",
    "rotations",
    "cold_catalog",
}
_DATA = _FLEET | {
    "group",
    "groups",
    "writes",
    "catalog_rotations",
    "isolated_reopens",
    "post_recovery_writes",
    "data_placement",
    "placement_sha256",
    "post_recovery_placement",
    "post_recovery_checkpoints",
}
_DRILL_FIELDS = {
    "kind-lite-recovery": {
        *_LITE_TIMINGS,
        "archive",
        "original_archive",
        "archive_sha256",
        "restored_sha256",
        "document_sha256",
        "lite_restore",
        "file_protection",
        "rejections",
    },
    "kind-catalog-rotation": _FLEET | {"backend", "catalog_writes"},
    "kind-data-rotation": _DATA,
    "kind-volume-recovery": _DATA
    | {
        "volumes",
        "post_restore_writes",
        "restored_envelopes",
        "restored_checkpoints",
        "post_restore_checkpoints",
        "post_restore_placement",
    },
}
_RUN_FIELDS = {
    "environment",
    "cluster",
    "cluster_uid",
    "node_roster",
    "started_at",
    "completed_at",
}
_REPORT_FIELDS = {"audit", "status", "binary_sha256"} | _RUN_FIELDS


def _verify_lite_timings(report, limit=float("inf")):
    archive, restore = (report.get(field) for field in _LITE_TIMINGS)
    if (
        type(archive) not in (int, float)
        or type(restore) not in (int, float)
        or not 0 < archive < restore < limit
    ):
        raise ValueError("invalid kind Lite rekey timings")


def _verify_lite(report):
    _verify_lite_timings(report)
    archive = report["archive"]
    file = report["file_protection"]
    restore = report["lite_restore"]
    original = report["original_archive"]
    for stream, key in ((original, "original"), (archive, "replacement")):
        require_restore_envelope(stream, "afe", required=True)
        binary_digest(stream["sha256"])
        if (
            stream["payload_format"] not in PLAIN_AFE_PAYLOADS
            or archive_ciphers(stream) is None
            or not valid_archive_size(stream["size_bytes"])
            or stream["wrapping_key_id"] != key
        ):
            raise ValueError("invalid kind archive rotation input")
    require_restore_envelope(file, "aflite", required=True)
    if (
        report["rejections"] != LITE_REJECTIONS
        or original["stream_id"] == archive["stream_id"]
        or original["sha256"] == archive["sha256"]
        or original["payload_format"] != archive["payload_format"]
        or binary_digest(archive["sha256"]) != report["archive_sha256"]
        or not valid_lite_recovery(file)
        or file["sha256"] != report.get("restored_sha256")
        or file["sha256"] in (original["sha256"], archive["sha256"])
        or not valid_lite_restore(
            restore, lite_probe_digest("record", report["document_sha256"])
        )
        or file["documents"] != 1
        or file["wrapping_key_id"] != "destination"
        or restore["file_protection"] != file
    ):
        raise ValueError("inconsistent kind Lite recovery")


def volume_binding(incarnation, report, source):
    """Associated data for a sealed copy of this rotated voter."""
    voter = source["voter"]
    rotations = {
        row["voter"]: row["rotation_receipts_sha256"]
        for row in report["rotation_restarts"]
    }
    # The placement digest alone loses range order. The rotation receipt
    # binds the voter's enrolled stores, keys, controls and local auth.
    return bytes.fromhex(
        canonical_json_sha256(
            [
                "antfly/kind-volume/v2",
                incarnation,
                report["binary_sha256"],
                report["placement_sha256"],
                list(data_groups(report)),
                voter,
                rotations[voter],
                report["post_recovery_checkpoints"].get(str(voter)),
                source["source_uid"],
                source["source_volume"],
                source["source_volume_uid"],
                source["source_path_sha256"],
            ]
        )
    )


def volume_capture_digest(identity, row):
    # Replay checks the commitment recorded at authenticated capture.
    # Only the live worker has the ephemeral decryption key. Authenticate
    # the saved report separately using its independently recorded digest.
    return canonical_json_sha256(
        [
            "antfly/kind-volume-capture/v1",
            identity.hex(),
            row["archive_bytes"],
            row["sha256"],
        ]
    )


def volume_reopen(voter, rotations, auth_sha256):
    """Commit the exact directory digests checked in the cold voter's pod."""
    stores = {
        row["store"]: row["envelope_sha256"]
        for row in rotations
        if row["voter"] == voter
    }
    if not stores:
        raise ValueError("missing kind volume reopen inventory")
    return dict(
        version=1,
        envelopes=1 + len(stores),
        envelopes_sha256=canonical_json_sha256(
            ["antfly/kind-volume-reopen/v1", voter, auth_sha256, stores]
        ),
    )


def volume_restore_digest(report, row):
    """Join the authenticated source to its replacement and recovery cut."""
    voter = str(row["voter"])
    # Catalog members have no shard cursors. The capture already binds each
    # voter's rotation, store identities, original PVC, placement and binary.
    return canonical_json_sha256(
        [
            "antfly/kind-volume-restore/v1",
            row["capture_sha256"],
            row["voter"],
            row["restored_uid"],
            row["restored_volume"],
            row["restored_volume_uid"],
            row["restored_path_sha256"],
            row["restored_auth_sha256"],
            row["reopened"],
            report["restored_checkpoints"].get(voter),
            report["post_restore_checkpoints"].get(voter),
        ]
    )


_VOLUME_FIELDS = {
    "voter",
    "source_uid",
    "source_volume",
    "source_volume_uid",
    "source_path_sha256",
    "archive_bytes",
    "sha256",
    "capture_sha256",
    "restored_uid",
    "restored_volume",
    "restored_volume_uid",
    "restored_path_sha256",
    "restored_auth_sha256",
    "reopened",
    "restore_sha256",
}


def _verify_volumes(report, claims, auth, incarnation):
    copies = report["volumes"]
    if not isinstance(copies, list) or len(copies) != len(claims):
        raise ValueError("incomplete volume recovery")
    # A replacement must be distinct from every source, including the
    # sources of other voters. Check physical volumes independently of PVCs.
    string_set([row[k] for row in copies for k in ("source_uid", "restored_uid")])
    string_set([row[k] for row in copies for k in ("source_volume", "restored_volume")])
    string_set(
        [row[k] for row in copies for k in ("source_volume_uid", "restored_volume_uid")]
    )
    string_set(
        [
            binary_digest(row[k])
            for row in copies
            for k in ("source_path_sha256", "restored_path_sha256")
        ]
    )
    string_set([binary_digest(row["sha256"]) for row in copies])
    rotations = report["rotations"] + report["catalog_rotations"]
    for row in copies:
        voter = row["voter"]
        if type(voter) is not int or claims.get(voter) != row["source_uid"]:
            raise ValueError("volume source differs from rotation PVC")
        if row.get("restored_auth_sha256") != auth[voter]:
            raise ValueError("restored auth differs from rotation PVC")
        if (
            type(row.get("archive_bytes")) is not int
            or not VOLUME_OVERHEAD
            < row["archive_bytes"]
            <= VOLUME_LIMIT + VOLUME_OVERHEAD
        ):
            raise ValueError("incomplete sealed volume")
        identity = volume_binding(incarnation, report, row)
        if row.get("capture_sha256") != volume_capture_digest(identity, row):
            raise ValueError("volume capture differs from rotated voter")
        reopened = row.get("reopened")
        if (
            row.keys() != _VOLUME_FIELDS
            or not isinstance(reopened, dict)
            or type(reopened.get("version")) is not int
            or type(reopened.get("envelopes")) is not int
            or reopened != volume_reopen(voter, rotations, auth[voter])
            or row["restore_sha256"] != volume_restore_digest(report, row)
        ):
            raise ValueError("volume restore differs from reopened voter")
    _count(
        report,
        "restored_envelopes",
        len(rotations) + len(auth),
    )
    _count(report, "post_restore_writes", len(data_groups(report)))


def _verify_fleet(report, audit):
    catalog = audit == "kind-catalog-rotation"
    volumes = audit == "kind-volume-recovery"
    order = [1, 2, 3] if catalog else [4, 5, 6, 1, 2, 3]
    identity = verify_receipts(report)
    if not catalog:
        incarnation, applications = identity
        progress = DataProgress(applications)
    claims = verify_restarts(report, order)
    auth = {row["voter"]: row["auth"]["sha256"] for row in report["rotation_restarts"]}
    cold = report["cold_catalog"]
    if cold.get("auth_sha256") != [auth[n] for n in (1, 2, 3)]:
        raise ValueError("cold catalog auth inventory changed")
    if cold["pvc_uids"] != [claims[n] for n in (1, 2, 3)]:
        raise ValueError("cold catalog PVC inventory changed")
    groups = () if catalog else data_groups(report)
    width = 1 if catalog else len(groups)
    _count(report, "offline_writes", 3 * width)
    # The fixture commits once before rotation and twice per data voter
    # (catalog voter for the catalog-only drill), then once after recovery.
    for index, (check, restart, voter) in enumerate(
        zip(report["rolling_checks"], report["rotation_restarts"], order, strict=True)
    ):
        _count(check, "voter", voter)
        committed = 1 + 2 * min(index + 1, 3)
        _count(check, "tables", committed if catalog else 1)
        if not catalog:
            if data_groups(check) != groups:
                raise ValueError("unexpected kind group order")
            _count(check, "local_rows_per_voter", committed * width)
        if voter in (4, 5, 6):
            progress.restart(check.get("data_checkpoints"), voter)
            before = check["data_checkpoints"]["before"][str(voter)]
            if restart.get("initial_wals_sha256") != initial_wal_digest(before):
                raise ValueError("kind WAL pins differ from pre-rotation checkpoints")
        elif "data_checkpoints" in check or "initial_wals_sha256" in restart:
            raise ValueError("unexpected catalog restart data checkpoints")
    _count(cold, "tables", 7 if catalog else 1)
    if catalog:
        if report["backend"] != "quepaxa-catalog":
            raise ValueError("unexpected catalog backend")
        _count(report, "catalog_writes", 8)
        return
    verify_data_placement(report, groups, incarnation)
    for row, voter in zip(report["isolated_reopens"], (4, 5, 6), strict=True):
        _count(row, "voter", voter)
        _count(row, "local_rows", 7 * width)
        if row["pvc_uid"] != claims[voter]:
            raise ValueError("isolated recovery PVC changed")
        if row.get("auth_sha256") != auth[voter]:
            raise ValueError("isolated recovery auth changed")
    progress.after_isolation(report["isolated_reopens"])
    progress.after_write(report.get("post_recovery_checkpoints"))
    _count(report, "post_recovery_writes", width)
    _count(report, "writes", (9 if volumes else 8) * width)
    if volumes:
        progress.sample(report.get("restored_checkpoints"), (4, 5, 6))
        progress.after_write(report.get("post_restore_checkpoints"))
        _verify_volumes(report, claims, auth, incarnation)


def _kind_uid(value, resource):
    """The local kind API server allocates canonical UUIDs to these resources."""
    if isinstance(value, str) and len(value) == 36:
        try:
            uid = UUID(value)
        except ValueError:
            pass
        else:
            if uid.int and str(uid) == value:
                return value
    raise ValueError(f"invalid kind {resource} UID")


def _kind_get(config, cluster, *query):
    result = subprocess.run(
        [
            "kubectl",
            "--kubeconfig",
            str(config),
            "--context",
            "kind-" + cluster,
            "get",
            *query,
        ],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        check=True,
        timeout=30,
    )
    return json.loads(result.stdout, object_pairs_hook=unique_fields)


def _observe_cluster(config, cluster):
    # A kind name survives cluster recreation. Pin the system namespace
    # created at bootstrap using the same isolated context as the drill.
    namespace = _kind_get(config, cluster, "namespace", "kube-system", "-o", "json")
    if (
        not isinstance(namespace, dict)
        or namespace.get("apiVersion") != "v1"
        or namespace.get("kind") != "Namespace"
        or not isinstance(meta := namespace.get("metadata"), dict)
        or meta.get("name") != "kube-system"
        or meta.get("deletionTimestamp") is not None
        or not isinstance(status := namespace.get("status"), dict)
        or status.get("phase") != "Active"
    ):
        raise ValueError("expected an active kind kube-system namespace")
    return _kind_uid(meta.get("uid"), "cluster")


# Bound a local observation independently of the number of data shards.
MAX_KIND_NODES = 256
_DNS_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")


def _node_roster(rows, cluster_uid, *, live=False):
    if not isinstance(rows, list) or not 0 < len(rows) <= MAX_KIND_NODES:
        raise ValueError("invalid kind node roster size")
    names = set()
    uids = {cluster_uid}
    for row in rows:
        if not isinstance(row, dict) or row.keys() != {"name", "uid", "role"}:
            raise ValueError("invalid kind node roster entry")
        name = row["name"]
        uid = _kind_uid(row["uid"], "node")
        if (
            not isinstance(name, str)
            or len(name) > 253
            or not all(_DNS_LABEL.fullmatch(label) for label in name.split("."))
            or name in names
            or uid in uids
            or row["role"] not in ("control-plane", "worker")
        ):
            raise ValueError("invalid or duplicate kind node identity")
        names.add(name)
        uids.add(uid)
    if not any(row["role"] == "control-plane" for row in rows):
        raise ValueError("missing kind control-plane node")
    ordered = sorted(rows, key=lambda row: row["name"])
    if not live and ordered != rows:
        raise ValueError("unsorted kind node roster")
    return ordered


def _observe_nodes(config, cluster, cluster_uid):
    # Ask for one bounded API page. Never accept a subset as the full roster.
    page = _kind_get(config, cluster, "--raw", f"/api/v1/nodes?limit={MAX_KIND_NODES}")
    if (
        not isinstance(page, dict)
        or page.get("kind") != "NodeList"
        or page.get("apiVersion") != "v1"
        or not isinstance(meta := page.get("metadata"), dict)
        or meta.get("continue", "") != ""
        or type(remaining := meta.get("remainingItemCount", 0)) is not int
        or remaining != 0
        or not isinstance(items := page.get("items"), list)
        or len(items) > MAX_KIND_NODES
    ):
        raise ValueError("invalid or incomplete kind node list")
    rows = []
    for node in items:
        if (
            not isinstance(node, dict)
            or node.get("kind", "Node") != "Node"
            or node.get("apiVersion", "v1") != "v1"
            or not isinstance(meta := node.get("metadata"), dict)
            or meta.get("deletionTimestamp") is not None
            or not isinstance(labels := meta.get("labels"), dict)
            or not all(isinstance(value, str) for value in labels.values())
        ):
            raise ValueError("invalid or terminating kind node")
        # kind workers normally have no explicit role label.
        control = "node-role.kubernetes.io/control-plane" in labels
        if control and "node-role.kubernetes.io/worker" in labels:
            raise ValueError("conflicting kind node roles")
        rows.append(
            {
                "name": meta.get("name"),
                "uid": meta.get("uid"),
                "role": "control-plane" if control else "worker",
            }
        )
    return _node_roster(rows, cluster_uid, live=True)


def _check_run(report, *, cluster=None, max_age=None):
    """A saved local receipt never qualifies a hosted environment."""
    name = report.get("cluster")
    if (
        report.get("environment") != "kind"
        or (cluster is not None and name != cluster)
        or not isinstance(name, str)
        or not name
        or not name.isprintable()
        or name.strip() != name
    ):
        raise ValueError("unexpected kind cluster or environment")
    cluster_uid = _kind_uid(report.get("cluster_uid"), "cluster")
    # Older standalone receipts can still be checked without inferring nodes.
    if "node_roster" in report:
        _node_roster(report["node_roster"], cluster_uid)
    now = datetime.now(UTC)
    error = "unexpected kind drill time interval"
    start, end = audit_interval(report, not_after=now, error=error)
    if report.get("audit") == "kind-lite-recovery":
        # The UTC endpoints are truncated to seconds. A monotonic subinterval
        # can exceed their difference by strictly less than one second.
        _verify_lite_timings(report, (end - start).total_seconds() + 1)
    if max_age is not None and not fresh_observation(start, now, max_age):
        raise ValueError(error)


def qualify_report(report, expected, *, shards=None):
    """Validate the observed build and reconcile each stage of the local drill."""
    if not isinstance(report, dict) or report.get("status") != "verified":
        raise ValueError("incomplete kind recovery drill")
    if report.keys() & _RUN_FIELDS:
        _check_run(report)
    observed = binary_digest(report.get("binary_sha256"))
    if expected is not None and observed != binary_digest(expected):
        raise ValueError("kind recovery ran against a different Antfly binary")
    audit = report.get("audit")
    try:
        if audit not in _DRILL_FIELDS:
            raise ValueError("unknown kind recovery drill")
        if report.keys() - _REPORT_FIELDS - _DRILL_FIELDS[audit]:
            raise ValueError("out-of-scope kind recovery evidence")
        if shards is not None and (
            audit not in ("kind-data-rotation", "kind-volume-recovery")
            or len(data_groups(report)) != shards
        ):
            raise ValueError("unexpected kind shard count")
        if audit == "kind-lite-recovery":
            _verify_lite(report)
        else:
            _verify_fleet(report, audit)
    except (KeyError, TypeError, AttributeError, IndexError) as exc:
        raise ValueError("malformed kind recovery report") from exc


def main(drill, *, data=False):
    parser = argparse.ArgumentParser(description=drill.__doc__)
    parser.add_argument("--cluster", required=True)
    parser.add_argument("--image", required=True)
    if data:
        parser.add_argument("--shards", type=int, choices=(1, 3), default=1)
    parser.add_argument(
        "--binary-sha256",
        type=binary_digest,
        help="reject evidence unless the pod binary matches the candidate build",
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as directory:
        config = Path(directory) / "config"
        with config.open("x") as file:
            subprocess.run(
                ["kind", "get", "kubeconfig", "--name", args.cluster],
                stdout=file,
                check=True,
                timeout=30,
            )
        started = audit_timestamp()
        cluster_uid = _observe_cluster(config, args.cluster)
        nodes = _observe_nodes(config, args.cluster, cluster_uid)
        options = {"shards": args.shards} if data else {}
        report = drill(
            config,
            args.cluster,
            args.image,
            expected_binary=args.binary_sha256,
            **options,
        )
        qualify_report(report, args.binary_sha256, **options)
        if report.keys() & _RUN_FIELDS:
            raise ValueError("cannot relabel a previous kind drill")
        if _observe_cluster(config, args.cluster) != cluster_uid:
            raise ValueError("kind cluster UID changed during drill")
        if _observe_nodes(config, args.cluster, cluster_uid) != nodes:
            raise ValueError("kind node roster changed during drill")
        report.update(
            started_at=started,
            completed_at=audit_timestamp(),
            environment="kind",
            cluster=args.cluster,
            cluster_uid=cluster_uid,
            node_roster=nodes,
        )
        _check_run(report, cluster=args.cluster)
        print(json.dumps(report, sort_keys=True))


def _load_report(path, digest):
    source = PinnedInventory.load(path)
    if digest is not None and source.sha256 != digest:
        raise ValueError("kind report differs from approved digest")
    return source


def _finalize_replay(summary, pins, max_age):
    if not current_generations(pins):
        raise ValueError("kind report changed during verification")
    # Rechecking file identities consumes part of the evidence lifetime.
    _check_run(summary, max_age=max_age)
    return summary


def _reconcile(source, expected, *, cluster, shards):
    report = source.document
    qualify_report(report, expected, shards=shards)
    _check_run(report, cluster=cluster)
    return {
        "audit": report["audit"],
        "environment": "kind",
        "started_at": report["started_at"],
        "completed_at": report["completed_at"],
        **{key: report[key] for key in _LITE_TIMINGS if key in report},
        "cluster": report["cluster"],
        "cluster_uid": report["cluster_uid"],
        **({"node_roster": report["node_roster"]} if "node_roster" in report else {}),
        "binary_sha256": expected,
        "report_sha256": source.sha256,
        "status": "consistent",
    }


def qualify_suite(receipts, expected, *, cluster, shards, max_age):
    """Reconcile all local kind drills for one independently selected candidate."""
    expected = binary_digest(expected)
    if (
        not isinstance(cluster, str)
        or not cluster
        or type(shards) is not int
        or shards not in (1, 3)
        or type(max_age) is not int
        or max_age <= 0
        or len(receipts) != len(_DRILL_FIELDS)
    ):
        raise ValueError(
            "expected one pinned receipt per kind drill, cluster, shards and maximum age"
        )
    results = {}
    pins = []
    identities = set()
    nodes = None
    for path, digest in receipts:
        source = _load_report(Path(path), binary_digest(digest))
        audit = (
            source.document.get("audit") if isinstance(source.document, dict) else None
        )
        if not isinstance(audit, str) or audit not in _DRILL_FIELDS or audit in results:
            raise ValueError("unexpected or repeated kind drill")
        results[audit] = _reconcile(
            source,
            expected,
            cluster=cluster,
            shards=shards
            if audit in ("kind-data-rotation", "kind-volume-recovery")
            else None,
        )
        # Bind the exact same node lifetimes under the common namespace UID.
        # Emit the shared roster once in the suite summary.
        observed = results[audit].pop("node_roster", None)
        if observed is None:
            raise ValueError("missing kind node roster for suite")
        if nodes is not None and observed != nodes:
            raise ValueError("different kind node rosters across drills")
        nodes = observed
        for role, identity in drill_identities(source.document):
            if (role, identity) in identities:
                raise ValueError(f"reused {role} across kind drills")
            identities.add((role, identity))
        pins.extend(source.pins)

    # The four files are independent inputs. Recheck the earliest observation
    # and every input generation together after the last report has passed.
    cluster_uids = {item["cluster_uid"] for item in results.values()}
    if len(cluster_uids) != 1:
        raise ValueError("different kind cluster UIDs across drills")
    summary = {
        "audit": "kind-recovery-suite",
        "environment": "kind",
        "cluster": cluster,
        "cluster_uid": cluster_uids.pop(),
        "node_roster": nodes,
        "shards": shards,
        "binary_sha256": expected,
        "started_at": min(item["started_at"] for item in results.values()),
        "completed_at": max(item["completed_at"] for item in results.values()),
        "drills": results,
        "status": "consistent",
    }
    return _finalize_replay(summary, pins, max_age)


def replay(argv=None):
    parser = argparse.ArgumentParser(
        description="Reconcile a saved local kind report or all four pinned drills for a candidate."
    )
    parser.add_argument("report", type=Path, nargs="?")
    parser.add_argument(
        "--receipt",
        nargs=2,
        action="append",
        metavar=("PATH", "SHA256"),
        help="Repeat once per drill for --audit kind-recovery-suite",
    )
    parser.add_argument("--binary-sha256", required=True, type=binary_digest)
    parser.add_argument("--audit", required=True)
    parser.add_argument(
        "--cluster", help="require evidence from this named kind cluster"
    )
    parser.add_argument(
        "--max-age-seconds", type=int, help="maximum age of the earliest drill step"
    )
    parser.add_argument(
        "--report-sha256",
        type=binary_digest,
        help="Independently recorded digest of the complete drill report",
    )
    parser.add_argument("--shards", type=int, choices=(1, 3))
    args = parser.parse_args(argv)
    try:
        if args.audit == "kind-recovery-suite":
            if args.report is not None or args.report_sha256 is not None:
                raise ValueError("use --receipt for every kind drill in the suite")
            result = qualify_suite(
                args.receipt or [],
                args.binary_sha256,
                cluster=args.cluster,
                shards=args.shards,
                max_age=args.max_age_seconds,
            )
        else:
            if args.report is None or args.receipt:
                raise ValueError("expected one kind drill report")
            source = _load_report(args.report, args.report_sha256)
            result = _reconcile(
                source,
                args.binary_sha256,
                cluster=args.cluster,
                shards=args.shards,
            )
            if result["audit"] != args.audit:
                raise ValueError("unexpected kind drill")
            _finalize_replay(result, source.pins, args.max_age_seconds)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    replay()
