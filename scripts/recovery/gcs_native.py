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

"""Bind native backup byte comparisons to provider retirement inventories."""

import hashlib
import re
import uuid
from bisect import bisect_right

from .retirement_targets import KMS_KEY, NUMBER

from .authority import pin_file, read_verified_document
from .evidence import timestamp
from .gcs_inventory import valid_bucket_revision
from .key_dependency import BACKUP_FORMATS
from .object_inventory import valid_object_text
from .native import (
    audited_stages,
    generation_digest,
    publication_reference,
    publication_seal,
)
from .manifest_trust import attestation_path, match_trust


PIN_FIELDS = {"generation", "metageneration", "size_bytes", "sha256", "kms_key_name"}


def require(ok):
    if not ok:
        raise ValueError("managed backup differs from pinned inventory")


def validate_pin(pin):
    require(isinstance(pin, dict) and pin.keys() == PIN_FIELDS)
    require(
        NUMBER.fullmatch(pin["generation"]) and NUMBER.fullmatch(pin["metageneration"])
    )
    require(type(pin["size_bytes"]) is int and pin["size_bytes"] >= 0)
    require(re.fullmatch("[0-9a-f]{64}", pin["sha256"]))
    require(pin["kms_key_name"] is None or KMS_KEY.fullmatch(pin["kms_key_name"]))


def layout(plan):
    require(
        isinstance(plan, dict)
        and plan.keys()
        == {
            "version",
            "bucket",
            "project_number",
            "organization_id",
            "instance_id",
            "record_id",
            "backup_id",
            "objects",
            "zip",
        }
    )
    require(type(plan["version"]) is int and plan["version"] == 1)
    for key in ("organization_id", "instance_id", "record_id"):
        value = plan[key]
        require(
            isinstance(value, str)
            and str(uuid.UUID(value)) == value
            and uuid.UUID(value).int
        )
    require(NUMBER.fullmatch(plan["project_number"]))
    require(re.fullmatch("[a-z0-9][a-z0-9._-]*[a-z0-9]", plan["bucket"]))
    require(
        valid_object_text(plan["backup_id"])
        and plan["backup_id"].strip()
        and "\n" not in plan["backup_id"]
    )
    base = f"orgs/{plan['organization_id']}/instances/{plan['instance_id']}/"
    prefix = f"{base}backups/{plan['record_id']}/"
    bundle = f"{base}downloads/{plan['record_id']}.zip"
    require(isinstance(plan["objects"], dict) and plan["objects"])
    for name, pin in plan["objects"].items():
        require(
            valid_object_text(name)
            and "\\" not in name
            and all(part not in ("", ".", "..") for part in name.split("/"))
        )
        validate_pin(pin)
    validate_pin(plan["zip"])
    require(
        plan["zip"]["size_bytes"] > 0
        and any(pin["size_bytes"] for pin in plan["objects"].values())
    )
    return prefix, bundle


def copy_summary(plan, created, metageneration):
    """Receipt fields independently reproducible from the inventory and bucket audit."""
    require(valid_bucket_revision(created, metageneration))
    pins = [*plan["objects"].values(), plan["zip"]]
    return {
        "native_objects": len(plan["objects"]),
        "native_bytes": sum(pin["size_bytes"] for pin in plan["objects"].values()),
        "zip_bytes": plan["zip"]["size_bytes"],
        "scratch_cipher": "AES-256-GCM",
        "zip_generation": plan["zip"]["generation"],
        "bucket_created_at": created,
        "bucket_metageneration": metageneration,
        "credential_source": "google_application_default",
        "objects_with_kms_key": sum(pin["kms_key_name"] is not None for pin in pins),
        "objects_without_kms_key": sum(pin["kms_key_name"] is None for pin in pins),
    }


def validate_pins(pins, base):
    if not isinstance(pins, list) or not pins:
        raise ValueError("expected native GCS copy checks")
    for pin in pins:
        if not isinstance(pin, dict) or pin.keys() - {"signed_repository"} != {
            "inventory",
            "inventory_sha256",
            "report",
            "report_sha256",
        }:
            raise ValueError("invalid native GCS copy check")
        for field in ("inventory", "report"):
            _pin_file(pin, field, base)
        if "signed_repository" in pin:
            repo = pin["signed_repository"]
            if (
                not isinstance(repo, dict)
                or repo.keys()
                != {"scope_id", "ref", "audit_sha256", "stage", "stage_sha256"}
                or any(
                    not isinstance(value, str) or not value.strip()
                    for value in repo.values()
                )
                or not re.fullmatch("[0-9a-f]{64}", repo["audit_sha256"])
            ):
                raise ValueError("invalid signed repository pin")
            _pin_file(repo, "stage", base)


def _pin_file(pin, field, base):
    digest = pin[field + "_sha256"]
    if (
        not isinstance(pin[field], str)
        or not pin[field].strip()
        or not isinstance(digest, str)
        or not re.fullmatch("[0-9a-f]{64}", digest)
    ):
        raise ValueError("invalid native GCS evidence pin")
    pin[field] = (base / pin[field]).absolute()


def _load(pin, field, sources, observations=pin_file):
    pins = observations(pin[field])
    sources.extend(pins)
    return read_verified_document(
        pins,
        pin[field + "_sha256"],
        "native GCS evidence digest differs from plan",
    )


def match_copies(pins, audit, scan, sources, now, *, observations=pin_file):
    """Pin every live object in each selected backup and its separate ZIP.

    A checksum comparison adds no application-key or restore coverage.
    Historical generations keep their own provider dependencies.
    """
    live = {row["name"]: row for row in audit["copies"] if row["state"] == "live"}
    bundles = set()
    checked = {}
    prefixes = set()
    members = []
    signed = []
    for pin in pins:
        inventory = _load(pin, "inventory", sources, observations)
        prefix, bundle = layout(inventory)
        if (
            prefix in prefixes
            or inventory["bucket"] != audit["bucket"]
            or inventory["project_number"] != audit["project_number"]
        ):
            raise ValueError("duplicate or foreign native GCS backup")
        prefixes.add(prefix)
        report = _load(pin, "report", sources, observations)
        expected = copy_summary(
            inventory, audit["bucket_created_at"], audit["bucket_metageneration"]
        )
        expected.update(
            audit="gcs-native-copies",
            status="verified",
            inventory_sha256=pin["inventory_sha256"],
        )
        if (
            not isinstance(report, dict)
            or any(
                type(report.get(k)) is not type(v) or report[k] != v
                for k, v in expected.items()
            )
            or not timestamp(audit["completed_at"])
            <= timestamp(report["started_at"])
            <= timestamp(report["completed_at"])
            <= now
        ):
            raise ValueError("missing, inconsistent or stale native GCS copy check")
        # ZIP metadata authenticates the source backup ID as well as the
        # record path. Overlapping audits must describe the same source.
        scan.envelope_bindings.append(
            (
                (
                    "gcs_native_source",
                    audit["bucket"],
                    bundle,
                    inventory["zip"]["generation"],
                ),
                inventory["backup_id"],
            )
        )
        # A mirror can change bucket, object generations and storage keys.
        # The same ZIP bytes still contain exactly the same paths, lengths
        # and content. Keep the publication identity separate from the bytes.
        archive = inventory["zip"]
        generation = generation_digest(inventory["objects"])
        scan.envelope_bindings.extend(
            (
                (("archive_size", archive["sha256"]), archive["size_bytes"]),
                (("gcs_native_zip", archive["sha256"]), generation),
            )
        )
        if "signed_repository" in pin:
            signed.append((pin, inventory, report["completed_at"], generation))
        bundles.add(bundle)
        for name, item in inventory["objects"].items():
            checked[prefix + name] = (item, pin["report_sha256"])
            members.append((item["sha256"], prefix + name, bundle, name))
        checked[bundle] = (inventory["zip"], pin["report_sha256"])

    # Canonical record prefixes are disjoint. Only the closest preceding
    # prefix could cover an extra object, including a deeply nested file.
    ordered = sorted(prefixes)
    for name in live:
        if name in checked:
            continue
        pos = bisect_right(ordered, name)
        if pos and name.startswith(ordered[pos - 1]):
            raise ValueError("unexpected live native GCS object")
    for name, (item, _) in checked.items():
        copy = live.get(name)
        if copy is None or any(
            copy.get(key) != item[key]
            for key in ("generation", "metageneration", "size_bytes", "kms_key_name")
        ):
            raise ValueError("native GCS generation differs from retirement evidence")
        scan.envelope_bindings.append(
            (
                ("gcs_archive", audit["bucket"], name, item["generation"], ""),
                (item["sha256"], item["size_bytes"]),
            )
        )
    for digest, name, bundle, relative in members:
        scan.envelope_bindings.append(
            (("archive_size", digest), live[name]["size_bytes"])
        )
        scan.native_members.append(
            (digest, live[name], live[bundle], relative, checked[name][1])
        )
    if scan.resources is not None:
        for row in scan.resources:
            resource = row["resource"]
            name = resource.get("name")
            if resource.get("state") == "live" and name in checked:
                item, receipt = checked[name]
                row["native_copy"] = {
                    "kind": "zip" if name in bundles else "object",
                    "report_sha256": receipt,
                    "sha256": item["sha256"],
                    "size_bytes": item["size_bytes"],
                }
    stages = {}
    for pin, inventory, compared_at, generation in signed:
        repository = pin["signed_repository"]
        key = repository["stage"], repository["stage_sha256"]
        if key not in stages:
            stages[key] = _load(repository, "stage", sources, observations)
        stage = stages[key]
        scan.native_stages.append(
            (
                repository,
                inventory,
                stage,
                pin["report_sha256"],
                compared_at,
                generation,
            )
        )
    return {
        "backups": len(bundles),
        "native_objects": len(checked) - len(bundles),
        "zip_objects": len(bundles),
    }


def covered_by_signed_repositories(result, copies):
    """Only complete live ZIP and record sets can use linked cold drills."""
    checked = result.get("native_copy_checks")
    if not checked:
        return False
    # match_copies verifies disjoint sets of exact live generations.
    # link_repositories emits one verified publication per signed receipt.
    return (
        checked["backups"] == len(result.get("signed_repositories", ()))
        and checked["native_objects"] + checked["zip_objects"] == len(copies)
        and all(copy["state"] == "live" for copy in copies)
    )


def index_archives(index, dependencies, digest, repository):
    # A signed manifest references the ciphertext. Its own bytes do not
    # contain the catalog or shard envelopes. Index each blob separately.
    blobs = {row["path"]: row["content_sha256"] for row in repository or ()}
    for component in dependencies.components:
        if component.scope not in BACKUP_FORMATS or component.role == "s3_kms":
            continue
        content = blobs[component.member] if repository is not None else digest
        if content:
            index.setdefault(content, {})[component] = None


def attribute_members(reports):
    """Project independently authenticated dependencies onto matching GCS bytes."""
    wanted = {
        digest for _, _, scan in reports.values() for digest, *_ in scan.native_members
    }
    if not wanted:
        return
    components, origins = {}, {}
    for scope, (_, _, scan) in reports.items():
        for digest, uses in (scan.archive_components or {}).items():
            if digest in wanted:
                components.setdefault(digest, {}).update(uses)
                origins.setdefault(digest, set()).add(scope)
    for _, _, scan in reports.values():
        for digest, obj, bundle, member, receipt in scan.native_members:
            if digest not in components:
                continue
            for copy, kind in ((obj, "object"), (bundle, "zip")):
                resource = dict(
                    name=copy["name"],
                    generation=copy["generation"],
                    state="live",
                    native_member=member,
                    native_container=kind,
                )
                scan.native_member(
                    components[digest], resource, digest, origins[digest], receipt
                )


def link_repositories(scan, reports, results, *, local_audit, unverified):
    """Require a complete, separately audited generation for each selected ZIP."""
    links = {}
    signed_members = {}
    by_scope = {}
    batches = {}
    for pin, inventory, report, receipt, compared_at, generation in scan.native_stages:
        scope = pin["scope_id"]
        if scope not in reports or results[scope]["status"] == unverified:
            raise ValueError("signed repository audit unavailable")
        entry, audit, _ = reports[scope]
        if (
            entry["audit"] != local_audit
            or results[scope]["report_sha256"] != pin["audit_sha256"]
        ):
            raise ValueError("signed repository audit differs from plan")
        if scope not in by_scope:
            by_scope[scope] = {
                copy["ref"]: copy
                for copy in audit["copies"]
                if copy["format"] == "native_repository"
                and copy["status"] != "destruction_confirmed"
            }
        batch = scope, pin["stage_sha256"]
        if batch not in batches:
            batches[batch] = audited_stages(
                report, by_scope[scope], entry["inventory_sha256"]
            )
        staged = batches[batch].get(pin["ref"])
        if staged is None:
            raise ValueError("missing signed native generation")
        copy = by_scope[scope][pin["ref"]]
        digest = copy["manifest_sha256"]
        policy = copy["manifest_policy_generation"]
        if (
            type(policy) is not int
            or policy <= 0
            or copy["backup_id"] != inventory["backup_id"]
        ):
            raise ValueError("native backup identity or signing policy differs")
        trust = match_trust(copy, staged)
        objects = inventory["objects"]
        attestation = attestation_path(policy, digest)
        expected = {
            "refs/" + copy["backup_id"],
            "manifests/" + digest,
            "seals/" + digest,
            attestation,
        }
        for wrapper in copy["wrappers"]:
            content = wrapper["content_sha256"]
            name = "blobs/sha256/" + content
            expected.add(name)
            if (
                name not in objects
                or objects[name]["sha256"] != content
                or type(wrapper.get("size_bytes")) is not int
                or wrapper["size_bytes"] != objects[name]["size_bytes"]
            ):
                raise ValueError("native backup blob differs from signed repository")
        ref = publication_reference(
            copy["backup_id"], digest, staged["reference_revision"]
        )
        seal = publication_seal(digest, len(copy["wrappers"]))
        if (
            objects.keys() != expected
            or objects["refs/" + copy["backup_id"]]["size_bytes"] != len(ref)
            or objects["refs/" + copy["backup_id"]]["sha256"]
            != hashlib.sha256(ref).hexdigest()
            or objects["seals/" + digest]["size_bytes"] != len(seal)
            or objects["seals/" + digest]["sha256"] != hashlib.sha256(seal).hexdigest()
            or objects[attestation]["sha256"] != trust["signature_set_sha256"]
            or objects["manifests/" + digest]["sha256"] != digest
        ):
            raise ValueError("incomplete signed native generation")
        if staged["generation_sha256"] != generation:
            raise ValueError(
                "staged native generation differs from GCS bytes or local audit"
            )
        links[receipt] = {
            "compared_at": compared_at,
            "scope_id": scope,
            "ref": pin["ref"],
            "manifest_sha256": digest,
            "generation_sha256": staged["generation_sha256"],
            "manifest_policy_generation": policy,
            "manifest_trust": trust,
            "verified_object_count": len(copy["wrappers"]),
            "report_sha256": receipt,
            "stage_sha256": pin["stage_sha256"],
        }
        if scan.resources is not None:
            # A receipt pins both container generations. The same ciphertext
            # can appear in more than one independently signed publication.
            for wrapper in copy["wrappers"]:
                member = "blobs/sha256/" + wrapper["content_sha256"]
                signed_members[receipt, member] = {
                    "scope_id": scope,
                    "ref": pin["ref"],
                    "manifest_sha256": digest,
                    "generation_sha256": staged["generation_sha256"],
                    "path": wrapper["path"],
                    "role": wrapper["role"],
                    "stream_id": wrapper["stream_id"],
                }
    for resource in scan.resources or ():
        row = resource["resource"]
        if "native_member" in row:
            source = signed_members.get(
                (resource["native_report_sha256"], row["native_member"])
            )
            if source is not None:
                resource["signed_member"] = source
        native = resource.get("native_copy")
        if native and native["report_sha256"] in links:
            native["signed_repository"] = links[native["report_sha256"]]
    return list(links.values())
