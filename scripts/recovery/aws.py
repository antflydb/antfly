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

"""AWS CLI adapter for read-only storage and recovery evidence."""

import json
import subprocess

from .evidence import VerificationError, remaining_seconds, unique_fields


def aws(region, profile, service, operation, *arguments, timeout=90):
    command = ["aws", "--region", region, "--output", "json", "--no-cli-pager"]
    if profile:
        command.extend(["--profile", profile])
    result = subprocess.run(
        [*command, service, operation, *arguments],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    if result.returncode:
        raise VerificationError(f"AWS {service} {operation} failed")
    payload = json.loads(result.stdout, object_pairs_hook=unique_fields)
    if not isinstance(payload, dict):
        raise VerificationError("expected an AWS response object")
    return payload


def bounded_request(request, region, profile, deadline, *, limit=None):
    """Share one monotonic cutoff across audit and recovery identities."""

    def invoke(*operation):
        timeout = remaining_seconds(deadline)
        if limit is not None:
            timeout = min(timeout, limit)
        try:
            response = request(region, profile, *operation, timeout=timeout)
        except subprocess.TimeoutExpired:
            # A CLI timeout can include the private object name and staging path.
            raise VerificationError("AWS recovery request timed out") from None
        remaining_seconds(deadline)
        return response

    return invoke
