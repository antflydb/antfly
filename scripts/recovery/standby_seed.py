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

"""Generation-bound encrypted HA seed roles shared by collection and replay."""

from pathlib import Path
from typing import NamedTuple


class Seed(NamedTuple):
    path: Path
    scope: str
    command: str
    validation: str

    def content(self, path):
        return path.parents[len(self.path.parts) - 1]


SEEDS = {
    "auth_seed": Seed(
        Path("auth/auth-seed.afe"),
        "antfly/standby/auth-seed/v1",
        "verify-auth-seed",
        "credentials_validated",
    ),
    "metadata_seed": Seed(
        Path("standalone-metadata.afe"),
        "antfly/standby/metadata-seed/v1",
        "verify-metadata-seed",
        "metadata_validated",
    ),
}
