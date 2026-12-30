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

"""Crash and resume a single kind rotation without sharing controller memory."""

import json
import multiprocessing
import os
from dataclasses import dataclass, replace
from typing import Callable

from recovery.kind import (
    ROTATION_STOPS,
    delete_resource,
    rotation_inventory,
    rotation_receipt_digest,
)
from recovery.rolling import digest
from recovery.evidence import unique_fields

# Do not put raw CLI output or keyring data into Kubernetes evidence.
_FIELDS = (
    "format",
    "store_id",
    "sha256",
    "index_format",
    "required_wal_cipher",
    "envelope_cipher",
    "wrapping_key_id",
    "key_dependency",
    "wal_controls",
)
_BINDING = "antfly.io/rotation-checkpoint"


@dataclass(frozen=True)
class _Boundary:
    """Public resource identities observed before starting a fresh worker."""

    checkpoint: str
    pin: str | None
    pod_uid: str | None


@dataclass(frozen=True)
class Rotation:
    run: Callable
    kube: list
    voter: int
    claim: str
    binary: str
    targets: list
    preparation: dict
    interruption: dict
    replacement: dict
    prior: _Boundary | None = None

    @property
    def name(self):
        return f"voter-{self.voter}"

    @property
    def plan(self):
        return digest(
            [
                self.voter,
                self.claim,
                self.binary,
                self.targets,
                self.preparation,
                self.interruption,
                self.replacement,
            ]
        )

    def get(self, kind, name):
        raw = self.run(
            self.kube + ["get", kind, name, "--ignore-not-found", "-o", "json"]
        )
        return json.loads(raw) if raw.strip() else None

    def check_claim(self, binding=None):
        claim = self.get("pvc", self.name)
        if not self.claim or not claim or claim["metadata"]["uid"] != self.claim:
            raise RuntimeError("rotation PVC changed")
        meta = claim["metadata"]
        if meta.get("deletionTimestamp"):
            raise RuntimeError("rotation PVC is terminating")
        if binding is not None and meta.get("annotations", {}).get(_BINDING) != binding:
            raise RuntimeError("rotation PVC checkpoint changed")
        return meta

    def check_pod(self, pod, step, expected_exit):
        uid = pod["metadata"]["uid"]
        containers = pod["status"].get("initContainerStatuses", [])
        if (
            not uid
            or pod["metadata"].get("deletionTimestamp")
            or len(containers) != 1
            or containers[0]["name"] != step
            or containers[0]["restartCount"] != 0
            or containers[0]["state"].get("terminated", {}).get("exitCode")
            != expected_exit
        ):
            raise RuntimeError(f"unverified {step} on {self.name}")
        return uid

    def check_manifest(self, pod, desired, binding=None):
        # Ignore scheduling and API defaults, but compare the full volume
        # sources, command, key mounts and identities of both containers.
        if not pod or pod["metadata"].get("annotations", {}).get(_BINDING) != binding:
            raise RuntimeError("unexpected pod checkpoint")
        actual, planned = pod["spec"], desired["spec"]
        for key in ("restartPolicy", "automountServiceAccountToken", "volumes"):
            if actual.get(key) != planned[key]:
                raise RuntimeError(f"unexpected rotation pod {key}")
        for group in ("initContainers", "containers"):
            if len(actual.get(group, [])) != 1:
                raise RuntimeError("unexpected rotation containers")
            observed, expected = actual[group][0], planned[group][0]
            for field in (
                "name",
                "image",
                "imagePullPolicy",
                "command",
                "args",
                "volumeMounts",
                "env",
                "envFrom",
                "lifecycle",
                "workingDir",
            ):
                if observed.get(field) != expected.get(field):
                    raise RuntimeError(f"unexpected {group} {field}")

    def checked_logs(self, step, uid, expected_exit, *, binding=None):
        # kubectl logs addresses a name, not a UID. Re-check after reading
        # before using the output to pin a checkpoint or advance rotation.
        output = self.run(self.kube + ["logs", self.name, "-c", step])
        current = self.get("pod", self.name)
        if not current or self.check_pod(current, step, expected_exit) != uid:
            raise RuntimeError(f"rotation pod changed while reading {step} logs")
        desired = {
            "prepare-rotation": self.preparation,
            "interrupt-rotation": self.interruption,
            "rotate": self.replacement,
        }[step]
        self.check_manifest(current, desired, binding)
        return output

    def clean_inventory(self, output, *, checkpoint=False):
        rows = rotation_inventory(
            output, self.voter, self.targets, 1, checkpoint=checkpoint
        )
        return [{field: row[field] for field in _FIELDS} for row in rows]

    def predecessor(self, pod):
        self.check_manifest(pod, self.preparation)
        uid = self.check_pod(pod, "prepare-rotation", 77)
        before = self.checked_logs("prepare-rotation", uid, 77)
        if not before.rstrip().endswith("\ninventory-ready"):
            raise RuntimeError("missing inventory marker")
        return dict(
            plan=self.plan,
            prepared=uid,
            inventory=self.clean_inventory(before),
        )

    def checkpoint(self, record):
        self.run(
            self.kube + ["create", "-f", "-"],
            {
                "apiVersion": "v1",
                "kind": "ConfigMap",
                "metadata": {"name": self.name + "-rotation"},
                "immutable": True,
                "data": {"checkpoint": json.dumps(record, allow_nan=False)},
            },
        )

    def load(self, config):
        if not config or config.get("immutable") is not True:
            raise RuntimeError("missing immutable rotation checkpoint")
        if not config["metadata"].get("uid") or config["metadata"].get(
            "deletionTimestamp"
        ):
            raise RuntimeError("rotation checkpoint identity unavailable")
        record = json.loads(
            config["data"]["checkpoint"], object_pairs_hook=unique_fields
        )
        if record["plan"] != self.plan or not record["prepared"]:
            raise RuntimeError("unrelated rotation checkpoint")
        before = "\n".join(
            json.dumps(row, allow_nan=False) for row in record["inventory"]
        )
        rotation_inventory(before, self.voter, self.targets, 1, checkpoint=True)
        binding = digest([config["metadata"]["uid"], record])
        return record["prepared"], before, binding

    def check_binding(self, binding):
        _, _, observed = self.load(self.get("configmap", self.name + "-rotation"))
        if observed != binding:
            raise RuntimeError("rotation checkpoint changed")
        self.check_claim(binding)

    def verify_interruption(self, pod, before, binding):
        if not pod:
            raise RuntimeError("missing interrupted rotation pod")
        self.check_manifest(pod, self.interruption, binding)
        uid = self.check_pod(pod, "interrupt-rotation", 78)
        output = self.checked_logs("interrupt-rotation", uid, 78, binding=binding)
        if output.rstrip().splitlines()[-1:] != ["rotation-interrupted"]:
            raise RuntimeError("missing interruption marker")
        if self.clean_inventory(output) != self.clean_inventory(
            before, checkpoint=True
        ):
            raise RuntimeError("interrupted rotation changed predecessor inventory")
        self.check_binding(binding)
        return uid

    def reconcile(self, boundary=lambda _: None, *, inject=False):
        # Recover the inventory from Kubernetes. The supervisor supplies only
        # identities to recheck before changing any observed resource.
        claim = self.check_claim()
        pin = claim.get("annotations", {}).get(_BINDING)
        config = self.get("configmap", self.name + "-rotation")
        pod = self.get("pod", self.name)
        if self.prior is not None and (
            pin != self.prior.pin
            or self.load(config)[2] != self.prior.checkpoint
            or (pod["metadata"]["uid"] if pod else None) != self.prior.pod_uid
        ):
            raise RuntimeError("rotation resources changed across worker restart")
        if pin is None:
            # Until the claim independently pins the inventory, compare it
            # with the original pod logs, even after a failed create response.
            if pod is None:
                raise RuntimeError("lost predecessor evidence")
            record = self.predecessor(pod)
            if config is None:
                self.checkpoint(record)
                boundary("checkpointed")
            # Reading the original logs may block. Recheck the immutable
            # object before pinning its identity on the PVC.
            config = self.get("configmap", self.name + "-rotation")
            _, _, binding = self.load(config)
            if binding != digest([config["metadata"]["uid"], record]) or (
                self.prior is not None and binding != self.prior.checkpoint
            ):
                raise RuntimeError("checkpoint differs from original receipts")
            # A concurrent claim update cannot receive a stale binding.
            self.run(
                self.kube
                + [
                    "annotate",
                    "pvc",
                    self.name,
                    f"{_BINDING}={binding}",
                    "--resource-version=" + claim["resourceVersion"],
                ]
            )
            boundary("pinned")
        prepared, before, binding = self.load(config)
        self.check_claim(binding)
        if pod and pod["metadata"]["uid"] == prepared:
            self.check_manifest(pod, self.preparation)
            self.check_pod(pod, "prepare-rotation", 77)
            # The checkpoint may have changed while the pod was read or
            # the PVC was annotated. Preserve the original inventory logs
            # until both live resources still agree on the same binding.
            self.check_binding(binding)
            delete_resource(self.run, self.kube, "pods", self.name, prepared)
            boundary("deleted")
            pod = None
        if pod and pod["spec"]["initContainers"][0]["name"] == "interrupt-rotation":
            uid = self.verify_interruption(pod, before, binding)
            delete_resource(self.run, self.kube, "pods", self.name, uid)
            # Restart with a partially rewrapped volume and neither pod's
            # logs. The new worker must recover from the pinned inventory.
            boundary("interruption_removed")
            pod = None
        if pod is None:
            self.check_binding(binding)
            replacement = dict(self.interruption if inject else self.replacement)
            replacement["metadata"] = dict(
                replacement["metadata"], annotations={_BINDING: binding}
            )
            self.run(self.kube + ["create", "-f", "-"], replacement)
            if inject:
                self.run(
                    self.kube
                    + [
                        "wait",
                        "--for=jsonpath={.status.phase}=Failed",
                        "pod/" + self.name,
                        "--timeout=75s",
                    ]
                )
                boundary("rewrapped")
            boundary("created")
            pod = self.get("pod", self.name)
        self.check_manifest(pod, self.replacement, binding)
        return prepared, before, binding, pod

    def _worker(self, cut, expected):
        def interrupt(step):
            if step == cut:
                os._exit(expected)

        self.reconcile(interrupt, inject=cut == "rewrapped")

    def exercise(self):
        # Spawn instead of forking the parent with its credentials and
        # port-forward descriptors. A crash must happen at each intended cut.
        stops = []
        rotation = self
        for cut, expected in ROTATION_STOPS:
            worker = multiprocessing.get_context("spawn").Process(
                target=rotation._worker, args=(cut, expected)
            )
            worker.start()
            worker.join()
            if worker.exitcode != expected:
                raise RuntimeError(f"rotation worker missed {cut} boundary")
            if cut == "checkpointed":
                prepared, before, original = self.load(
                    self.get("configmap", self.name + "-rotation")
                )
            else:
                # Workers recover using Kubernetes state alone. Independently
                # check that the supervisor observed one checkpoint throughout,
                # even if both the PVC annotation and ConfigMap are replaced.
                self.check_binding(original)
            if cut in ("checkpointed", "pinned"):
                uid = prepared
            elif cut == "rewrapped":
                # The pod can disappear before the next worker starts. Its UID
                # and exit status alone cannot establish the intended crash.
                uid = interrupted = self.verify_interruption(
                    self.get("pod", self.name), before, original
                )
            elif cut in ("deleted", "interruption_removed"):
                if self.get("pod", self.name) is not None:
                    raise RuntimeError("unexpected pod at rotation restart")
                uid = None
            stops.append(cut)
            if cut != "created":
                pin = None if cut == "checkpointed" else original
                rotation = replace(self, prior=_Boundary(original, pin, uid))

        # The final worker already created the successor. Reconciliation here
        # could silently recreate a lost pod and certify a different restart.
        pod = self.get("pod", self.name)
        self.check_manifest(pod, self.replacement, original)
        self.check_binding(original)
        return interrupted, prepared, before, original, pod, stops


@dataclass(frozen=True)
class ResumedVoter:
    """Keep the live check separate from the public restart receipt."""

    rotation: Rotation
    restart: dict
    receipts: list

    def confirm(self):
        rotation, restart = self.rotation, self.restart
        if (
            restart["voter"] != rotation.voter
            or restart["pvc_uid"] != rotation.claim
            or len(self.receipts) != len(rotation.targets)
            or any(row["voter"] != rotation.voter for row in self.receipts)
            or restart["rotation_receipts_sha256"]
            != rotation_receipt_digest(self.receipts, restart, rotation.binary)
        ):
            raise RuntimeError("rotation receipts changed before fleet checkpoint")
        binding = restart["checkpoint_sha256"]
        rotation.check_binding(binding)
        pod = rotation.get("pod", rotation.name)
        rotation.check_manifest(pod, rotation.replacement, binding)
        containers = pod["status"].get("containerStatuses", [])
        if (
            rotation.check_pod(pod, "rotate", 0) != restart["resumed_pod_uid"]
            or pod["status"].get("phase") != "Running"
            or len(containers) != 1
            or containers[0]["name"] != pod["spec"]["containers"][0]["name"]
            or containers[0].get("ready") is not True
            or containers[0].get("restartCount") != 0
        ):
            raise RuntimeError("resumed voter changed before fleet checkpoint")
