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

import pytest
from paddle_compare import native_samples


def test_native_comparison_requires_all_warmups_and_runs():
    rows = [f"DB run {j} ns {j + 1} diff 0.00001 flips 0" for j in range(16)]
    raw = "\n".join(rows)
    assert native_samples(raw) == (list(range(4, 17)), 1e-5)
    for invalid in (
        raw + raw,
        "\n".join(rows[1:]),
        raw.replace("flips 0", "flips 1", 1),
        raw.replace("0.00001", "nan", 1),
        raw.replace("0.00001", "0.0001", 1),
    ):
        with pytest.raises(ValueError):
            native_samples(invalid)
