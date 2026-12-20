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

"""Validate and sign trusted tenant benchmark inventory and controller exports."""

import argparse
import json
import re
import time
from pathlib import Path

from tenant_capacity import outage_plan, validate_root
from tenant_evidence import (
    ControllerRecords,
    _timestamp,
    _unique_object,
    kind,
    load_signer,
    write_record,
)


def validate_inventory(inventory, local_processes):
    endpoints = list(inventory["ingress"])
    names = {validate_root(url, local_processes=local_processes) for url in endpoints}
    if len(names) != len(endpoints) or len(names) < 3:
        raise ValueError("expected at least three distinct ingress locations")
    _, targets = outage_plan(endpoints, inventory, [], [], complete=True)
    return {host for host, _, _ in targets}


def publish_placement(
    path, signer, inventory, deployment, revision, until, *, local_processes=False
):
    start = time.time()
    if not deployment.strip() or not revision.strip() or _timestamp(until) <= start:
        raise ValueError("expected deployment, revision and future placement expiry")
    validate_inventory(inventory, local_processes)
    write_record(
        path,
        {
            "kind": kind("placement", local_processes),
            "deployment": deployment,
            "revision": revision,
            "valid_from_unix": start,
            "valid_until_unix": until,
            "inventory": inventory,
        },
        signer,
    )


def publish_events(path, signer, controller, export, *, expected_challenge=None):
    # The controller logs the run challenge alongside its own events. Never
    # assign a new run ID to an unbound list of historical host interruptions.
    controller.check_validity()
    if signer.public_key() != controller.key:
        raise ValueError("controller signing key differs from inventory key")
    events = export["events"]
    challenge = {k: v for k, v in export.items() if k != "events"}
    run = challenge.get("run_id")
    if expected_challenge is None:
        expected_challenge = controller.challenge
    if (
        not isinstance(run, str)
        or not re.fullmatch("[0-9a-f]{32}", run)
        or challenge != expected_challenge
        or challenge != {**controller.challenge, "run_id": run}
    ):
        raise ValueError("controller export must include this placement's challenge")
    hosts = validate_inventory(controller.inventory, controller.local_processes)
    if not isinstance(events, list) or controller.index_events(events).keys() != hosts:
        raise ValueError("expected a complete controller event log")
    previous = controller.start
    for event in sorted(events, key=lambda e: e["down_unix"]):
        if event["down_unix"] < previous or event["up_unix"] > time.time():
            raise ValueError("overlapping or future controller events")
        previous = event["up_unix"]
    write_record(
        path, {"kind": kind("outages", controller.local_processes), **export}, signer
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--signing-key", type=Path, required=True)
    commands = parser.add_subparsers(dest="command", required=True)
    placement = commands.add_parser("placement")
    placement.add_argument("--deployment", required=True)
    placement.add_argument("--revision", required=True)
    placement.add_argument("--valid-until-unix", required=True, type=int)
    events = commands.add_parser("events")
    events.add_argument("--controller-key", required=True, type=Path)
    events.add_argument("--placement", required=True, type=Path)
    events.add_argument("--challenge", required=True, type=Path)
    for command in (placement, events):
        command.add_argument("source", type=Path)
        command.add_argument("output", type=Path)
    args = parser.parse_args()
    try:
        signer = load_signer(args.signing_key)
        source = json.loads(args.source.read_bytes(), object_pairs_hook=_unique_object)
        if args.command == "placement":
            publish_placement(
                args.output,
                signer,
                source,
                args.deployment,
                args.revision,
                args.valid_until_unix,
            )
        else:
            controller = ControllerRecords(args.controller_key, args.placement)
            challenge = json.loads(
                args.challenge.read_bytes(), object_pairs_hook=_unique_object
            )
            publish_events(
                args.output, signer, controller, source, expected_challenge=challenge
            )
    except (OSError, KeyError, TypeError, ValueError) as error:
        parser.error(str(error))


if __name__ == "__main__":
    main()
