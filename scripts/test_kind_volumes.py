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

import json

import pytest

pytest.importorskip("cryptography")

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

import kind_encrypted_volumes as volumes


@pytest.mark.parametrize(
    "change", ["cluster", "voter", "pvc", "ciphertext", "truncate", "key"]
)
def test_reject_mismatched_physical_copy(tmp_path, change):
    path = tmp_path / "archive"
    cipher = AESGCM(AESGCM.generate_key(bit_length=256))
    args = ["fixture", 4, "uid"]
    original = b"physical volume data"
    volumes.seal(cipher, path, original, volumes.binding(*args))
    assert volumes.unseal(cipher, path, volumes.binding(*args)) == original
    if change == "cluster":
        args[0] = "other"
    if change == "voter":
        args[1] = 5
    if change == "pvc":
        args[2] = "replaced"
    if change == "ciphertext":
        blob = bytearray(path.read_bytes())
        blob[12] ^= 1
        path.write_bytes(blob)
    if change == "truncate":
        path.write_bytes(path.read_bytes()[:-1])
    if change == "key":
        cipher = AESGCM(AESGCM.generate_key(bit_length=256))
    with pytest.raises(InvalidTag):
        volumes.unseal(cipher, path, volumes.binding(*args))


def test_keep_all_claims_if_last_copy_fails(tmp_path, monkeypatch):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    drill.claims = {node: str(node) for node in drill.diagnostic_nodes}
    commands = []

    def run(args):
        command = args[len(drill.kube) :]
        commands.append(command)
        if command[:2] == ["get", "pods"]:
            return json.dumps({"items": []})
        return ""

    monkeypatch.setattr(volumes, "run", run)
    monkeypatch.setattr(
        drill, "bound_volumes", lambda: {str(n): str(n) for n in drill.diagnostic_nodes}
    )
    monkeypatch.setattr(drill, "helpers", lambda capture: [])
    monkeypatch.setattr(drill, "disconnect", lambda node: None)
    monkeypatch.setattr(drill, "pvc_uid", lambda node: drill.claims[node])
    monkeypatch.setattr(drill, "archive", lambda node: b"copy" if node != 6 else b"")
    with pytest.raises(ValueError, match="fixture size"):
        drill.replace_volumes(tmp_path)
    assert not any(command[:2] == ["delete", "pvc"] for command in commands)


@pytest.mark.parametrize("capture", [True, False])
def test_copy_helpers_bind_volumes_to_voter_topology(monkeypatch, capture):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    pods = {}
    monkeypatch.setattr(
        drill, "create", lambda kind, name, **fields: pods.update({name: fields})
    )
    monkeypatch.setattr(volumes, "run", lambda args: "")
    drill.scope = "test-scope"
    drill.endpoints = {
        f"voter-{node}": f"192.0.2.{node}"
        for node in drill.diagnostic_nodes
        if node not in volumes.NODES
    }
    drill.helpers(capture=capture)
    for node in drill.diagnostic_nodes:
        drill.launch(node, 2)
        helper = pods[f"copy-{node}"]
        voter = pods[f"voter-{node}"]
        expected = "catalog" if node in volumes.NODES else "data"
        assert helper["metadata"]["labels"] == {"app": expected}
        assert voter["metadata"]["labels"]["app"] == expected
        assert voter["spec"]["containers"][0]["command"][1] == (
            "metadata" if node in volumes.NODES else "data"
        )
        spec = helper["spec"]
        assert spec["affinity"] == voter["spec"]["affinity"]
        (rule,) = spec["affinity"]["podAntiAffinity"][
            "requiredDuringSchedulingIgnoredDuringExecution"
        ]
        assert rule["labelSelector"]["matchLabels"] == {"app": expected}
        assert rule["topologyKey"] == "kubernetes.io/hostname"
        assert not spec["automountServiceAccountToken"]
        (disk,) = spec["volumes"]
        assert disk["persistentVolumeClaim"] == {
            "claimName": f"voter-{node}",
            "readOnly": capture,
        }


def test_reject_duplicate_physical_volumes(monkeypatch):
    drill = volumes.VolumeDrill("unused", "fixture", "fixture")
    claims = [
        {"metadata": {"uid": str(n)}, "spec": {"volumeName": "same"}}
        for n in drill.diagnostic_nodes
    ]
    monkeypatch.setattr(volumes, "run", lambda args: json.dumps({"items": claims}))
    with pytest.raises(RuntimeError, match="distinct bound volumes"):
        drill.bound_volumes()
