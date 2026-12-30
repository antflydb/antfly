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

"""Independent retirement evidence for the packaged filesystem stores."""

import hashlib
import json
import secrets
import shutil
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _verify_fleet_recovery(binary, inventory, audit, rings, fmt, locations):
    """Reopen independent restored copies with the correct generation's keyring."""
    base = inventory.parent
    report = base / "roots.audit.json"
    report.write_text(json.dumps(audit))
    digest = hashlib.sha256(inventory.read_bytes()).hexdigest()
    roots = {}
    for copy in json.loads(inventory.read_bytes())["copies"]:
        ref = copy["ref"]
        restored = shutil.copytree(base / copy["path"], base / f"restored-{ref}")
        roots[ref] = dict(path=restored.name, keyring=str(rings[ref]))
    inputs = base / "mounts.json"
    inputs.write_text(
        json.dumps(
            dict(
                version=1,
                scopes=dict(
                    roots=dict(
                        inventory=inventory.name, inventory_sha256=digest, roots=roots
                    )
                ),
            )
        )
    )
    drill = base / "roots.recovery.json"
    verifier = (
        Path(__file__).resolve().parents[3] / "scripts/verify_artifact_recovery.py"
    )
    command = [
        sys.executable,
        verifier,
        inputs,
        "--antfly",
        binary,
        "--recovery-identity",
        "test",
    ]
    # A distinct directory containing a hard-linked envelope is still
    # dependent on the original inode. Try the same bytes both ways.
    marker = base / roots["historical"]["path"] / "artifact.key"
    source = base / "retained-first" / "artifact.key"
    assert marker.read_bytes() == source.read_bytes()
    marker.unlink()
    marker.hardlink_to(source)
    rejected = subprocess.run(command, capture_output=True, timeout=60)
    assert rejected.returncode == 2
    assert json.loads(rejected.stdout) == {
        "status": "unverified",
        "reason": "artifact_recovery_failed",
    }
    marker.unlink()
    shutil.copy2(source, marker)
    drill.write_bytes(subprocess.check_output(command, timeout=60))
    targets = audit["retiring_keys"]
    plan = base / "retirement.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                not_before=audit["started_at"],
                valid_until=(
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                fleet_retiring_keys=targets,
                artifact_recovery=dict(
                    path=drill.name,
                    recovery_identity="test",
                    sha256=hashlib.sha256(drill.read_bytes()).hexdigest(),
                ),
                scopes=[
                    dict(
                        id="roots",
                        audit="retained-backup-keys",
                        scope=dict(repository_roots=[], directory_envelope_roots=[]),
                        retained_roots={
                            str(path.resolve()): dict(kind=fmt, refs=[ref])
                            for ref, path in locations.items()
                        },
                        inventory=inventory.name,
                        inventory_sha256=digest,
                        report=report.name,
                        retiring_keys=targets,
                        retiring_archive_ciphers=[],
                    )
                ],
            )
        )
    )
    script = (
        Path(__file__).resolve().parents[3]
        / "scripts/verify_key_retirement_evidence.py"
    )
    result = subprocess.run(
        [sys.executable, script, plan], capture_output=True, timeout=30
    )
    assert result.returncode == 1, (result.stdout, result.stderr)
    fleet = json.loads(result.stdout)["fleet"]
    assert fleet["artifact_recovery"]["status"] == "verified"
    assert fleet["artifact_recovery"]["copy_count"] == len(rings)
    dependencies = {
        row["key"]: {item["ref"] for item in row["dependencies"]}
        for row in fleet["keys"]
    }
    current = next(c for c in audit["copies"] if c["ref"] == "current")
    assert dependencies == {
        "first": {"historical"},
        current["data_key_id"]: {"current", "historical"},
    }


def check_retained_root(
    binary,
    root,
    namespace,
    keyring,
    active_key,
    *,
    spool=False,
    rekeyed=None,
    workflow_owner=None,
):
    staged = root.parent / f"retained-{active_key}"
    root = shutil.copytree(root, staged)
    command, option, fmt = (
        ("verify-pgwire-spool", "--spool-keyring", "pgwire_spool")
        if spool
        else ("verify-artifacts", "--artifact-keyring", "artifact_root")
    )
    if workflow_owner is not None:
        assert not spool
        command = "verify-workflow-artifacts"
        option = "--workflow-keyring"
        fmt = "workflow_artifacts"
    verify = [binary, "storage", command, root, workflow_owner or namespace, keyring]
    report = json.loads(subprocess.check_output(verify, timeout=30))
    assert report["format"] == fmt and report["namespace"] == namespace
    assert report["wrapping_key_id"] == active_key
    assert (
        report["envelope_sha256"]
        == hashlib.sha256((root / "artifact.key").read_bytes()).hexdigest()
    )
    # Independent framing check for the complete retained tree, fences included.
    files = {path: path.read_bytes() for path in root.rglob("*") if path.is_file()}
    leaves = sorted(
        hashlib.sha256(
            path.relative_to(root).as_posix().encode() + hashlib.sha256(data).digest()
        ).digest()
        for path, data in files.items()
    )
    assert (
        report["sha256"]
        == hashlib.sha256(
            b"antfly/artifact-inventory/v1\0" + b"".join(leaves)
        ).hexdigest()
    )
    assert report["physical_bytes"] == sum(map(len, files.values()))
    assert report["file_count"] == len(files)
    assert report["object_cipher_counts"] == {
        "aes256-gcm": report["verified_object_count"]
    }
    assert (
        subprocess.run(
            [*verify, "--max-input-bytes", str(report["physical_bytes"] - 1)],
            capture_output=True,
            timeout=30,
        ).returncode
        != 0
    )
    inventory = root.parent / f"retained-{active_key}.json"
    copy = {
        field: report[field]
        for field in ("format", "namespace", "sha256", "envelope_sha256")
    }
    if workflow_owner is not None:
        copy["owner"] = workflow_owner
    inventory.write_text(
        json.dumps(
            {"version": 1, "copies": [dict(copy, ref="retained", path=root.name)]}
        )
    )

    def check(key, code, status, *extra):
        script = (
            Path(__file__).resolve().parents[3]
            / "scripts/verify_retained_backup_keys.py"
        )
        result = subprocess.run(
            [
                sys.executable,
                script,
                inventory,
                "--antfly",
                binary,
                option,
                keyring,
                "--retiring-key",
                key,
                *extra,
            ],
            capture_output=True,
            timeout=45,
        )
        assert result.returncode == code, (result.stdout, result.stderr)
        evidence = json.loads(result.stdout)
        assert evidence["status"] == status, result.stdout
        return evidence

    check(
        "first",
        1 if active_key == "first" else 0,
        "retirement_dependency" if active_key == "first" else "verified_clear",
    )
    if active_key == "first":
        # Removing an otherwise valid file must invalidate the pinned tree.
        payloads = [path for path in files if files[path][-84:-80] == b"AFSR"]
        assert len(payloads) == report["verified_object_count"]
        floors = [
            path
            for path in files
            if path.parent.name == "floors"
            and path.parent.parent.name == ".upload-fences-v1"
        ]
        for path in payloads[:1] + floors[:1]:
            original = files[path]
            try:
                path.unlink()
                check("unrelated", 2, "unverified")
                path.write_bytes(bytes([original[0] ^ 1]) + original[1:])
                assert (
                    subprocess.run(verify, capture_output=True, timeout=30).returncode
                    != 0
                )
            finally:
                path.write_bytes(original)
        shutil.copy2(keyring, root.parent / "historical.keys")
    else:
        # Rewrapping the live store cannot release a retained older generation.
        historical = json.loads((root.parent / "retained-first.json").read_text())[
            "copies"
        ][0]
        historical.update(ref="historical", recovery_profile="historical")
        profiles = root.parent / "profiles.json"
        copies = [historical, dict(copy, ref="current", path=root.name)]
        rings = {"current": keyring, "historical": root.parent / "historical.keys"}
        locations = {"current": root, "historical": root.parent / "retained-first"}
        if rekeyed:
            replacement, proof, replacement_ring = rekeyed
            rings["replacement"] = replacement_ring
            locations["replacement"] = replacement
            copies.append(
                dict(
                    {
                        field: proof[field] if field != "owner" else copy[field]
                        for field in copy
                    },
                    ref="replacement",
                    path=replacement.name,
                    recovery_profile="replacement",
                )
            )
        profiles.write_text(
            json.dumps(
                {
                    ref: {"keyring": str(path)}
                    for ref, path in rings.items()
                    if ref != "current"
                }
            )
        )
        inventory.write_text(json.dumps({"version": 1, "copies": copies}))
        evidence = check(
            "first", 1, "retirement_dependency", "--keyring-profiles", profiles
        )
        assert {
            item["ref"]
            for item in evidence["copies"]
            if item["status"] == "requires_key"
        } == {"historical"}
        both = check(
            "first",
            1,
            "retirement_dependency",
            "--keyring-profiles",
            profiles,
            "--retiring-key",
            report["data_key_id"],
        )
        assert {
            item["ref"] for item in both["copies"] if item["status"] == "requires_key"
        } == {"historical", "current"}
        _verify_fleet_recovery(binary, inventory, both, rings, fmt, locations)
    return report


def check_workflow_retirement(binary, base, replica, roles, replacement, ring):
    roots = [str(replica.resolve() / member) for member in roles]
    _check_directory_retirement(
        binary,
        base,
        replica,
        roots,
        roles.keys(),
        replacement,
        ring,
        replica / "api-repair-jobs.restore-stage-a-1",
    )


def check_auth_retirement(binary, base, root, replacement, ring):
    _check_directory_retirement(
        binary,
        base,
        root,
        [str(root.resolve())],
        {"auth"},
        replacement,
        ring,
        root.with_name(root.name + ".restore-stage-a-1"),
    )


def check_standby_metadata_retirement(
    binary, base, retained, stores, ring, successor, *, generation
):
    """Pin the captured stream, stopped primary, installed store and a rewrapped copy."""
    from recovery_files import file_sha256

    owner = "antfly/standalone/metadata/v1"
    _, installed = stores
    rotated = shutil.copytree(
        installed,
        base / "rewrapped/metadata/local-state/metadata-apply-store",
        symlinks=True,
    )
    subprocess.run(
        [
            binary,
            "storage",
            "rewrap-directory-primary",
            rotated,
            owner,
            ring,
            successor,
        ],
        check=True,
        capture_output=True,
        timeout=60,
    )
    assert file_sha256(installed / "directory.key") != file_sha256(
        rotated / "directory.key"
    )
    audit_standby_metadata_retirement(
        binary,
        base,
        retained,
        stores,
        ring,
        {rotated: ("metadata-next", successor)},
        generation=generation,
        rotated=rotated,
    )


def standby_metadata_register(base, roots):
    """Pin each stopped metadata envelope independently of the audit."""
    from recovery_files import file_sha256

    envelopes = {
        str(key): dict(
            owner="antfly/standalone/metadata/v1",
            sha256=file_sha256(key).hex(),
            use="retained",
        )
        for key in (root / "directory.key" for root in roots)
    }
    assert roots and len(envelopes) == len(roots)
    register = base / ("standby-register-" + secrets.token_hex(16) + ".json")
    with register.open("x") as stream:
        json.dump(dict(version=1, envelopes=envelopes), stream)
    return register, file_sha256(register).hex()


def standby_seed_roots(retained, installed, generation):
    """Both retirement targets must use the operator's original capture ID."""
    assert installed.parents[3].name == "live-generations"
    return {
        str(retained.resolve()): dict(
            kind="capture", refs=[f"standby/{generation}/metadata"]
        ),
        str(installed.parents[4].resolve()): dict(
            kind="activation", refs=[f"standby-activation/1/{generation}/metadata"]
        ),
    }


def audit_standby_metadata_retirement(
    binary,
    base,
    retained,
    stores,
    ring,
    successors,
    *,
    generation,
    rotated=None,
    envelope_pin=None,
):
    """Reconcile immutable captures with every installed and rewrapped directory."""
    from recovery_files import file_sha256

    scripts = Path(__file__).resolve().parents[3] / "scripts"
    owner = "antfly/standalone/metadata/v1"
    primary, installed = stores
    assert primary != installed
    assert installed.parents[3].name == "live-generations"
    activation = installed.parents[4]
    roots = [primary, installed]
    if rotated is not None:
        roots.append(rotated)
        assert set(successors) == {rotated}
    else:
        assert set(successors) == set(roots)

    register, register_digest = envelope_pin or standby_metadata_register(base, roots)
    approved = register.read_bytes()
    assert hashlib.sha256(approved).hexdigest() == register_digest
    envelopes = json.loads(approved)["envelopes"]
    inventory = json.loads(
        subprocess.check_output(
            [
                sys.executable,
                "-m",
                "recovery.standby_inventory",
                retained,
                "--activation-root",
                activation,
                *(
                    arg
                    for root in roots
                    for arg in ("--standalone-metadata-store", root)
                ),
                "--replica-envelopes",
                register,
                register_digest,
            ],
            cwd=scripts,
            timeout=30,
        )
    )
    copies = {Path(row["path"]): row for row in inventory["copies"]}
    seed = retained / "generations" / generation / "content/standalone-metadata.afe"
    assert copies[seed]["format"] == "metadata_seed"
    activated = activation / "generations" / generation / seed.name
    assert activated != seed and file_sha256(activated) == file_sha256(seed)
    assert copies[activated]["format"] == "metadata_seed"
    assert copies[activated]["ref"] != copies[seed]["ref"]
    # Derive expected controls from the actual LSM directories independently
    # of the collector. Rewrap changes only the envelope and its key ID.
    expected = {seed: "metadata", activated: "metadata"}
    controls = {}
    for root in roots:
        key = root / "directory.key"
        assert copies[key]["format"] == "directory_key"
        expected[key] = successors[root][0] if root in successors else "metadata"
        controls[root] = []
        for member, kind in (
            ("wal.protection", "wal_protection"),
            ("wal/index", "wal_current"),
            ("wal/checkpoint.index", "wal_checkpoint"),
            ("wal/replay.index", "wal_replay"),
        ):
            path = root / member
            if root == rotated:
                assert path.exists() == (installed / member).exists()
            if kind in ("wal_checkpoint", "wal_replay") and not path.exists():
                continue
            control = copies[path]
            assert control["kind"] == kind and control["owner"] == owner
            assert control["envelope"] == str(key)
            assert control["envelope_sha256"] == envelopes[str(key)]["sha256"]
            if root == rotated:
                assert file_sha256(path) == file_sha256(installed / member)
            expected[path] = expected[key]
            controls[root].append(control["ref"])
    assert copies.keys() == expected.keys()
    assert len(copies) == len(inventory["copies"])
    profiles = ring.parent / "metadata-profiles.json"
    profiles.touch(mode=0o600, exist_ok=False)
    by_key = {key_id: {"keyring": str(path)} for key_id, path in successors.values()}
    assert len(by_key) == len(successors) and "metadata" not in by_key
    profiles.write_text(json.dumps(by_key))
    for path, key_id in expected.items():
        assert copies[path]["sha256"] == file_sha256(path).hex()
        if key_id in by_key:
            copies[path]["recovery_profile"] = key_id
    manifest = base / "standby-retirement.json"
    manifest.write_text(json.dumps(inventory))

    def audit_inventory(path):
        return subprocess.run(
            [
                sys.executable,
                scripts / "verify_retained_backup_keys.py",
                path,
                "--antfly",
                binary,
                "--require-key-descriptors",
                *(arg for root in roots for arg in ("--directory-envelope-root", root)),
                "--standalone-metadata-keyring",
                ring,
                "--keyring-profiles",
                profiles,
                "--retiring-key",
                "metadata",
            ],
            capture_output=True,
            timeout=90,
        )

    if rotated is None:
        # After both live directories rotate, either seed still needs the
        # predecessor. The retained and installed copies are separate duties.
        retained_ref, active_ref = copies[seed]["ref"], copies[activated]["ref"]
        omitted = base / "standby-missing-seeds.json"
        for missing in ({retained_ref}, {active_ref}, {retained_ref, active_ref}):
            omitted.write_text(
                json.dumps(
                    {
                        **inventory,
                        "copies": [
                            row
                            for row in inventory["copies"]
                            if row["ref"] not in missing
                        ],
                    }
                )
            )
            refused = audit_inventory(omitted)
            assert refused.returncode == 2 and not refused.stdout, (
                missing,
                refused.stderr,
            )
            assert b"incomplete or changed standby capture inventory" in refused.stderr
    audit = audit_inventory(manifest)
    assert audit.returncode == 1, (audit.stdout, audit.stderr)
    result = json.loads(audit.stdout)
    assert result["status"] == "retirement_dependency"
    refs = _check_standby_metadata_controls(result, controls, copies, expected, owner)
    report = base / "standby-audit.json"
    report.write_bytes(audit.stdout)
    scope = dict(
        id="standby",
        audit="retained-backup-keys",
        scope=dict(repository_roots=[], directory_envelope_roots=list(map(str, roots))),
        retained_roots=standby_seed_roots(retained, installed, generation),
        inventory=manifest.name,
        inventory_sha256=file_sha256(manifest).hex(),
        replica_envelopes=register.name,
        replica_envelopes_sha256=register_digest,
        report=report.name,
        report_sha256=file_sha256(report).hex(),
        key_dependency_version=1,
        retiring_keys=["metadata"],
        retiring_archive_ciphers=[],
    )
    proof = _replay_inventory_plan(scripts, base, scope, result, blocked=True)
    (approved,) = proof["scopes"]
    assert approved["replica_envelopes_sha256"] == register_digest
    assert {
        (key["key_reference"], key["key_version"]): {
            approved["resources"][use["resource_index"]]["resource"]["ref"]
            for use in key["resources"]
        }
        for key in proof["key_index"]
    } == {(key, None): uses for key, uses in refs.items()}
    for secret_path in (ring, *(path for _, path in successors.values())):
        assert str(secret_path) not in json.dumps([inventory, result, proof])
    return refs


def _check_standby_metadata_controls(result, controls, copies, expected, owner):
    rows = {row["ref"]: row for row in result["copies"]}
    coverage = {Path(row["path"]): row for row in result["directory_envelope_coverage"]}
    for root in controls:
        assert coverage[root]["metadata_wal_refs"] == sorted(controls[root])
        envelope = rows[copies[root / "directory.key"]["ref"]]
        assert envelope["index_format"] == "primary"
        assert envelope["required_wal_cipher"] == "aes256-gcm"
        assert all(
            rows[ref]["object_id"] == envelope["object_id"] for ref in controls[root]
        )
    source, restored, *replacements = (
        rows[copies[r / "directory.key"]["ref"]] for r in controls
    )
    assert source["object_id"] != restored["object_id"]
    if replacements:
        (replacement,) = replacements
        assert restored["object_id"] == replacement["object_id"]
    refs = {key: set() for key in expected.values()}
    for path, key_id in expected.items():
        row = rows[copies[path]["ref"]]
        refs[key_id].add(row["ref"])
        assert row["status"] == (
            "requires_key" if key_id == "metadata" else "verified_other_key"
        )
        assert (
            row["wrapping_key_id"] == row["key_dependency"]["key_reference"] == key_id
        )
        assert row["key_dependency"]["key_version"] is None
        if row["format"] != "metadata_seed":
            assert row["key_dependency"]["member"] == owner
    return refs


def qualify_inventory_operation(scripts, path, result):
    """Compare the durable inventory result with the independent fleet verifier."""
    source = path.read_bytes()
    cohort = json.loads(source)
    token = secrets.token_hex(16)
    state = path.parent / f"inventory-controller-{token}"
    state.mkdir(mode=0o700)
    controller = state / "authority"
    controller.touch(mode=0o600)
    controller.write_bytes(secrets.token_bytes(32))
    plan = state / "plan.json"
    plan.write_text(
        json.dumps(
            dict(
                version=1,
                backend="local",
                operation="reconcile",
                operation_id=token,
                limits=dict(
                    max_rows=1,
                    max_bytes=128 << 20,
                    memory_bytes=128 << 20,
                    concurrency=1,
                ),
                spec=dict(
                    plan=str(path.resolve(strict=True)),
                    plan_sha256=hashlib.sha256(source).hexdigest(),
                    keys=sorted(cohort["fleet_retiring_keys"]),
                    archive_ciphers=[],
                    scopes=sorted(row["id"] for row in cohort["scopes"]),
                ),
            )
        )
    )

    def invoke(action, *flags):
        receipt = subprocess.run(
            [
                sys.executable,
                "-B",
                scripts / "encryption_operation.py",
                action,
                "--plan",
                plan,
                "--state-dir",
                state,
                "--controller-secret-file",
                controller,
                *flags,
            ],
            capture_output=True,
            timeout=60,
        )
        assert receipt.returncode == 0, (receipt.stdout[:1024], receipt.stderr[:256])
        return json.loads(receipt.stdout)

    initial = invoke("plan")
    final = invoke(
        "advance", "--if-match", initial["checkpoint_sha256"], "--max-turns", "16"
    )
    assert final["phase"] == "complete" and final == invoke("status")
    assert "required_approval" not in final
    proof = final["evidence"]["verify"]
    manifest = result["dependency_manifest"]
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode()
    assert proof["dependency_manifest_sha256"] == hashlib.sha256(canonical).hexdigest()
    dependencies = sum(len(r["dependencies"]) for r in result["fleet"]["keys"])
    assert proof["dependencies"] == dependencies
    assert bool(dependencies) == (result["status"] == "retirement_dependency")
    assert final["evidence"]["retire"]["status"] == "inventory_only"
    assert final["evidence"]["retire"]["deletion_authorized"] is False
    return manifest


def qualify_directory_inventory(
    scripts,
    inventory,
    roots,
    report,
    target,
    *,
    blocked,
    envelope_pin=None,
    retained_roots=None,
):
    # Keep an independent copy. The stopped-voter verifier reuses its
    # output path on the next generation, even after a lost receipt.
    base = inventory.parent / ("inventory-observation-" + secrets.token_hex(16))
    base.mkdir(mode=0o700)
    frozen = base / "inventory.json"
    frozen.write_bytes(inventory.read_bytes())
    audit = base / "report.json"
    audit.write_text(json.dumps(report))
    scope = dict(
        id="directories",
        audit="retained-backup-keys",
        scope=dict(repository_roots=[], directory_envelope_roots=list(map(str, roots))),
        retained_roots=retained_roots or {},
        inventory=frozen.name,
        inventory_sha256=hashlib.sha256(frozen.read_bytes()).hexdigest(),
        report=audit.name,
        report_sha256=hashlib.sha256(audit.read_bytes()).hexdigest(),
        key_dependency_version=1,
        retiring_keys=[target],
        retiring_archive_ciphers=[],
    )
    if envelope_pin:
        source, pin = envelope_pin
        captured = base / "replica-envelopes.json"
        captured.write_bytes(source.read_bytes())
        assert hashlib.sha256(captured.read_bytes()).hexdigest() == pin
        scope.update(replica_envelopes=captured.name, replica_envelopes_sha256=pin)
    proof = _replay_inventory_plan(scripts, base, scope, report, blocked=blocked)
    if envelope_pin:
        (directory,) = proof["scopes"]
        assert directory["replica_envelopes_sha256"] == pin
    return proof


def _replay_inventory_plan(scripts, base, scope, report, *, blocked):
    plan = base / "retained-plan.json"
    plan.write_text(
        json.dumps(
            dict(
                version=3,
                require_audit_pins=True,
                not_before=report["started_at"],
                valid_until=(
                    datetime.now(timezone.utc) + timedelta(minutes=5)
                ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                fleet_retiring_keys=scope["retiring_keys"],
                scopes=[scope],
            )
        )
    )
    replay = subprocess.run(
        [
            sys.executable,
            scripts / "verify_key_retirement_evidence.py",
            plan,
            "--dependency-manifest",
        ],
        capture_output=True,
        timeout=30,
    )
    assert replay.returncode == int(blocked), (replay.stdout, replay.stderr)
    return qualify_inventory_operation(scripts, plan, json.loads(replay.stdout))


def _check_directory_retirement(
    binary, base, replica, roots, roles, replacement, ring, stage
):
    """Replay the native inventory against independent physical mounts."""
    inventory = replacement["retention_inventory"]
    manifest = base / "directory-inventory.json"
    manifest.write_text(json.dumps(inventory))
    scripts = Path(__file__).resolve().parents[3] / "scripts"
    command = [
        sys.executable,
        scripts / "verify_retained_backup_keys.py",
        manifest,
        "--antfly",
        binary,
        "--require-key-descriptors",
        *(v for root in roots for v in ("--directory-envelope-root", root)),
        "--directory-keyring",
        ring,
        "--retiring-key",
    ]
    report = base / "directory-audit.json"
    plan = base / "directory-plan.json"
    for target, expected in (("first", 0), ("second", 1)):
        audit = subprocess.run([*command, target], capture_output=True, timeout=60)
        assert audit.stdout, audit.stderr
        result = json.loads(audit.stdout)
        assert audit.returncode == expected, [
            (item.get("ref"), item.get("reason"))
            for item in result["copies"] + result["directory_envelope_coverage"]
            if item.get("reason")
        ]
        rows = result["copies"]
        keys = {row["ref"] for row in rows if row["format"] == "directory_key"}
        assert keys == roles
        assert len(rows) >= len(roles) * 3
        assert all(row["key_dependency"]["key_reference"] == "second" for row in rows)
        report.write_bytes(audit.stdout)
        scope = dict(
            id="directories",
            audit="retained-backup-keys",
            scope=dict(repository_roots=[], directory_envelope_roots=roots),
            inventory=manifest.name,
            inventory_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest(),
            key_dependency_version=1,
            report=report.name,
            retiring_keys=[target],
            retiring_archive_ciphers=[],
        )
        plan.write_text(
            json.dumps(
                dict(
                    version=3,
                    not_before=result["started_at"],
                    valid_until=(
                        datetime.now(timezone.utc) + timedelta(minutes=5)
                    ).strftime("%Y-%m-%dT%H:%M:%SZ"),
                    fleet_retiring_keys=[target],
                    scopes=[scope],
                )
            )
        )
        replay = subprocess.run(
            [sys.executable, scripts / "verify_key_retirement_evidence.py", plan],
            capture_output=True,
            timeout=30,
        )
        assert replay.returncode == expected, (replay.stdout, replay.stderr)
        if expected:
            dependencies = json.loads(replay.stdout)["fleet"]["keys"][0]["dependencies"]
            assert {item["ref"] for item in dependencies} == {
                row["ref"] for row in rows
            }
    # A full replica-root walk would include unrelated tables. A narrow
    # directory walk still has to discover siblings outside each live store.
    stage.mkdir()
    rejected = subprocess.run([*command, "first"], capture_output=True, timeout=60)
    assert rejected.returncode == 2 and b"pending " in rejected.stderr
    stage.rmdir()
    identity = replica / "root_identity.checkpoint"
    saved = identity.read_bytes()
    try:
        identity.write_bytes(bytes(len(saved)))
        rejected = subprocess.run([*command, "first"], capture_output=True, timeout=60)
        assert rejected.returncode == 2 and b"data root checkpoint" in rejected.stderr
    finally:
        identity.write_bytes(saved)
    missing = [row for row in inventory["copies"] if row.get("kind") != "wal_current"]
    manifest.write_text(json.dumps(dict(inventory, copies=missing)))
    rejected = subprocess.run([*command, "first"], capture_output=True, timeout=60)
    assert rejected.returncode == 2
