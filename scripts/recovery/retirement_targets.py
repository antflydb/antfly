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

from recovery.key_dependency import KeyDependency

KMS_KEY = re.compile(
    r"(?P<family>projects/[^/\s]+/locations/[^/\s]+/keyRings/[^/\s]+/cryptoKeys/[^/\s]+)"
    r"(?:/cryptoKeyVersions/(?P<version>[1-9][0-9]*))?"
)
NUMBER = re.compile(r"[1-9][0-9]*")


def kms_dependency(key, *, bucket_default=False):
    parsed = KMS_KEY.fullmatch(key) if isinstance(key, str) else None
    if not parsed:
        raise ValueError("invalid Cloud KMS resource name")
    return KeyDependency(
        "gcs",
        "bucket_default" if bucket_default else "object",
        parsed["family"],
        key_version=parsed["version"],
    )


class RetirementTargets:
    """Keep opaque IDs exact. Never infer a KMS project alias or key version."""

    def __init__(self, targets):
        self.keys = frozenset(targets)
        self._versions = defaultdict(set)
        self._aliases = defaultdict(set)
        for key in self.keys:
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

    def cloud(self, key, *, bucket_default=False):
        if key is None:
            return [], []
        dep = kms_dependency(key, bucket_default=bucket_default)
        return self.provider(dep, bucket_default=bucket_default)

    def provider(self, dependency, *, bucket_default=False):
        family, version = dependency.key_reference, dependency.key_version
        key = family + "/cryptoKeyVersions/" + version if version else family
        _, project, path = family.split("/", 2)
        matched = self.keys.intersection((key, family))
        # Numeric project IDs and names may refer to the same project.
        opposite = not NUMBER.fullmatch(project)
        unknown = set(self._aliases.get((path, opposite, ""), ()))
        # Bucket defaults describe future writes, not historical versions.
        if not bucket_default:
            unknown.update(self._aliases.get((path, opposite, version), ()))
            if not version:
                unknown.update(self._versions.get(family, ()))
        return sorted(matched), sorted(unknown)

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
            elif key in self.keys:
                matched.add(key)
        return matched, unknown - matched
