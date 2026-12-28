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

import xml.etree.ElementTree as ET

import pytest

from recovery import sdk_packages as packages


def report(tmp_path, clients, action="restore"):
    root = ET.Element("testsuite")
    case = ET.SubElement(
        root,
        "testcase",
        classname="test_managed_enrollment",
        name="test_native_encrypted_document_lifecycle[signed-cold-worker]",
    )
    properties = ET.SubElement(case, "properties")
    ET.SubElement(
        properties,
        "property",
        name="native_manifest_signatures",
        value="ML-DSA-87+SLH-DSA-SHA2-256s",
    )
    ET.SubElement(
        properties, "property", name="native_manifest_verifier", value="independent"
    )
    for role in ("backup", "restore", "admission"):
        for client in clients if role == action else packages.CLIENTS:
            ET.SubElement(
                properties, "property", name=f"packaged_{role}_client", value=client
            )
    path = tmp_path / "replay.xml"
    ET.ElementTree(root).write(path)
    return root, case, path


@pytest.mark.parametrize("action", ["backup", "restore", "admission"])
def test_package_drill_requires_every_entry_point(tmp_path, action):
    clients = [
        "go-module",
        "python-wheel",
        "npm-esm",
        "npm-cjs",
        "rust-crate",
        "zig-cli",
    ]
    _, _, path = report(tmp_path, clients)
    cases, _ = packages.verify_replays(path)
    assert cases == [
        "test_managed_enrollment.py::test_native_encrypted_document_lifecycle[signed-cold-worker]"
    ]
    for client in clients:
        for altered in (
            [item for item in clients if item != client],
            clients + [client],
            ["checkout" if item == client else item for item in clients],
        ):
            _, _, path = report(tmp_path, altered, action)
            with pytest.raises(ValueError, match=f"packaged {action} clients"):
                packages.verify_replays(path)


@pytest.mark.parametrize("outcome", ["failure", "error", "skipped"])
def test_package_drill_rejects_partial_success(tmp_path, outcome):
    root, case, path = report(tmp_path, packages.CLIENTS)
    ET.SubElement(case, outcome)
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="required test did not pass"):
        packages.verify_replays(path)


def test_package_drill_rejects_unsigned_case(tmp_path):
    root, case, path = report(tmp_path, packages.CLIENTS)
    case.set("name", "test_native_encrypted_document_lifecycle[unsigned]")
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="unexpected"):
        packages.verify_replays(path)


def test_package_drill_requires_independent_verification(tmp_path):
    root, case, path = report(tmp_path, packages.CLIENTS)
    case.find("./properties/property[@name='native_manifest_verifier']").set(
        "value", "writer"
    )
    ET.ElementTree(root).write(path)
    with pytest.raises(ValueError, match="native manifest evidence"):
        packages.verify_replays(path)
