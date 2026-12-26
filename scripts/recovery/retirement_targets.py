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

"""Index one approved set of retirement targets for repeated evidence checks."""

import re
from collections import defaultdict

from recovery import azure_inventory
from recovery.key_dependency import TENANT_SNAPSHOT, KeyDependency
from recovery.snapshots import EBS, GCP_DISK, VAULTS

GCS = "gcs-retirement"
S3 = "s3-retirement"

KMS_KEY = re.compile(
    r"(?P<family>projects/[^/\s]+/locations/[^/\s]+/keyRings/[^/\s]+/cryptoKeys/[^/\s]+)"
    r"(?:/cryptoKeyVersions/(?P<version>[1-9][0-9]*))?"
)
NUMBER = re.compile(r"[1-9][0-9]*")
KMS_KEY_ARN = re.compile(r"arn:[^:]+:kms:[^:]+:[0-9]{12}:key/[^/\s]+")


def _kms_component(key, scope, role):
    parsed = KMS_KEY.fullmatch(key) if isinstance(key, str) else None
    if not parsed:
        raise ValueError("invalid Cloud KMS resource name")
    return KeyDependency(scope, role, parsed["family"], key_version=parsed["version"])


def kms_dependency(key, *, bucket_default=False):
    return _kms_component(key, "gcs", "bucket_default" if bucket_default else "object")


def provider_dependencies(mode, references, *, default=False):
    """Keep the primary and associated positions even if a provider omits its key."""
    if mode not in (GCP_DISK, GCS, EBS, VAULTS, S3):
        raise ValueError("unknown retirement provider")
    components = []
    for index, key in enumerate(references):
        if key is None:
            continue
        role = "default" if default else ("associated" if index else "kms")
        if mode in (GCP_DISK, GCS):
            components.append(_kms_component(key, mode, role))
        else:
            components.append(KeyDependency(mode, role, key))
    return tuple(components)


def application_dependencies(decode, copy, scope_ciphers, fleet_ciphers):
    """Prefer complete evidence while preserving key-only observations.

    Only relax a fleet-requested upgrade to a key-only audit. A failed
    scope-required cipher check always invalidates the original audit.
    """
    if scope_ciphers:
        return decode(copy, True)
    if fleet_ciphers:
        try:
            return decode(copy, True)
        except (KeyError, ValueError, TypeError):
            # Missing or malformed coverage can never establish absence.
            # The caller records unresolved suites for this resource.
            return decode(copy, False)
    return decode(copy, False)


class RetirementTargets:
    """Keep opaque IDs exact. Never infer a KMS project alias or key version."""

    def __init__(self, targets):
        self.keys = frozenset(targets)
        self._vault = defaultdict(set)
        self._vault_versions = defaultdict(set)
        self._versions = defaultdict(set)
        self._aliases = defaultdict(set)
        for key in self.keys:
            vault = azure_inventory.vault_id(key)
            if vault:
                self._vault[vault[1], vault[2]].add(key)
                if vault[2]:
                    self._vault_versions[vault[1]].add(key)
            parsed = KMS_KEY.fullmatch(key)
            if not parsed:
                continue
            family, version = parsed["family"], parsed["version"] or ""
            _, project, path = family.split("/", 2)
            numeric = bool(NUMBER.fullmatch(project))
            self._aliases[path, numeric, version].add(key)
            if version:
                self._versions[family].add(key)
                # Unknown versions can conflict with any version of an alias.
                self._aliases[path, numeric, None].add(key)

    def match(self, component):
        """Classify one use identically for an individual audit and a fleet plan."""
        if component.scope in (azure_inventory.SCOPE, TENANT_SNAPSHOT):
            vault = azure_inventory.vault_id(component.key_reference)
            if vault:
                return self._vault_matches(vault, component.key_version)
        if component.scope in (GCS, GCP_DISK, "gcs") or (
            component.scope == TENANT_SNAPSHOT
            and KMS_KEY.fullmatch(component.key_reference)
        ):
            return self._cloud_matches(component)
        if component.scope in (EBS, VAULTS, S3):
            return self.keys.intersection((component.key_reference,)), set()
        return self.application((component.key_reference,))

    def match_all(self, components):
        matched, unresolved = set(), set()
        for component in components:
            used, unknown = self.match(component)
            matched.update(used)
            unresolved.update(unknown)
        return matched, unresolved - matched

    def required_keys(self, components):
        """Scope reports have no unresolved-key list. Never emit a partial verdict."""
        matched, unresolved = self.match_all(components)
        if unresolved:
            raise ValueError("unresolved archive key version or project alias")
        return matched

    def cloud(self, key, *, bucket_default=False):
        components = provider_dependencies(GCS, (key,), default=bucket_default)
        matched, unknown = self.match_all(components)
        return sorted(matched), sorted(unknown)

    def _cloud_matches(self, dependency):
        bucket_default = dependency.role in ("default", "bucket_default")
        family, version = dependency.key_reference, dependency.key_version
        key = family + "/cryptoKeyVersions/" + version if version else family
        _, project, path = family.split("/", 2)
        matched = self.keys.intersection((key, family))
        # Numeric project IDs and names may refer to the same project.
        opposite = not NUMBER.fullmatch(project)
        unknown = set(self._aliases.get((path, opposite, ""), ()))
        # Only an unversioned default describes future writes without a
        # specific version. An explicit version still needs alias resolution.
        if version or not bucket_default:
            unknown.update(self._aliases.get((path, opposite, version), ()))
            if not version:
                unknown.update(self._versions.get(family, ()))
        return matched, unknown

    def _vault_matches(self, vault, version=None):
        family = vault[1]
        if version is not None:
            if vault[2] or not re.fullmatch("[0-9a-fA-F]{32}", version):
                raise ValueError("expected Azure vault family and separate key version")
            version = version.lower()
        else:
            version = vault[2]
        matched = set(self._vault.get((family, None), ()))
        if version:
            matched.update(self._vault.get((family, version), ()))
            return matched, set()
        # An unversioned archive reference cannot rule out any retained version.
        return matched, set(self._vault_versions.get(family, ()))

    def application(self, references):
        matched, unknown = set(), set()
        for key in references:
            if key is None:
                continue
            if not isinstance(key, str) or not key.strip():
                raise ValueError("invalid fleet key evidence")
            if self._aliases and KMS_KEY.fullmatch(key):
                used, unresolved = self.cloud(key)
                matched.update(used)
                unknown.update(unresolved)
            elif self._vault and (vault := azure_inventory.vault_id(key)):
                used, unresolved = self._vault_matches(vault)
                matched.update(used)
                unknown.update(unresolved)
            elif key in self.keys:
                matched.add(key)
        return matched, unknown - matched
