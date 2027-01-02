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

"""Audit both local storage reports without running Antfly or mounting volumes."""

import json

from . import drill_report, encryption_release, local_cluster
from . import local_transport as local


def qualify_suite(receipts, *, binary_sha256, max_age_seconds):
    """Reconcile the ordinary and replacement fleets against one CLI digest."""
    seen = set()

    def verify(focus, report, digests):
        encryption_release.verify_storage_report(focus, report, digests)
        local_cluster.reconcile(report["local_storage_recovery"].values(), seen)

    return drill_report.audit_suite(
        "storage",
        receipts,
        focuses=(local.LOCAL_STORAGE_FOCUS, local.LOCAL_VOLUME_FOCUS),
        ordered=True,
        digests={"antfly": binary_sha256},
        verify=verify,
        max_age_seconds=max_age_seconds,
    )


def main(argv=None):
    args = drill_report.suite_parser(__doc__).parse_args(argv)
    result = qualify_suite(
        args.receipt,
        binary_sha256=args.binary_sha256,
        max_age_seconds=args.max_age_seconds,
    )
    print(json.dumps(result, sort_keys=True, indent=2))


if __name__ == "__main__":
    main()
