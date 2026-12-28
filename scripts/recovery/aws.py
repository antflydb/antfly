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


def complete_listing(report):
    """Require an aggregate or an unfiltered, complete first page."""
    # KMS reports Truncated/NextMarker. EC2, Backup and the CLI paginator
    # use tokens. S3 also echoes starting markers, sometimes as empty text.
    # A falsey non-string cannot prove a cursor was absent.
    return (
        isinstance(report, dict)
        and not {"Error", "Errors", "error"}.intersection(report)
        and report.get("Truncated", False) is False
        and report.get("IsTruncated", False) is False
        and all(
            report.get(field, "") == ""
            for field in (
                "NextToken",
                "nextToken",
                "NextMarker",
                "NextKeyMarker",
                "NextUploadIdMarker",
                "NextVersionIdMarker",
                "KeyMarker",
                "UploadIdMarker",
                "VersionIdMarker",
                "Delimiter",
            )
        )
    )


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
