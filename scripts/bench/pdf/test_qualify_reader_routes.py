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

from qualify_reader_routes import scores


def test_scores_count_whole_labels_and_amounts():
    labels = {"body": ["Ledger 1042.75"], "numbers": ["1042.75", "EFTA12"]}
    partial = scores("Ledger 1042.750 Ledger 1042.75.50 1,1042.75 EFTA123", labels)
    assert (partial["labels_found"], partial["exact_numbers"]) == (0, 0)

    exact = scores("Ledger 1042.75. EFTA12, Ledger 1042.75", labels)
    assert (
        exact["labels_found"],
        exact["exact_numbers"],
        exact["duplicate_labels"],
    ) == (
        1,
        2,
        1,
    )


def test_archive_region_labels_and_duplicate_heading(tmp_path, monkeypatch, capsys):
    import hashlib
    import json
    import sys

    import pytest

    image = pytest.importorskip("PIL.Image")
    import archive_reader_trial as trial

    path = tmp_path / "sample.jpg"
    image.new("L", (2, 1)).save(path)
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    boxes = [(0, 0, 1, 1), (1, 0, 2, 1)]
    monkeypatch.setattr(
        trial, "PAGES", {"sample": (digest, boxes, ["Title", "Value"], ["42"])}
    )
    results = iter(
        [
            {"status": "partial"},
            {"status": "complete", "text": "Title"},
            {"status": "complete", "text": "Value 42"},
        ]
    )
    monkeypatch.setattr(trial, "read", lambda *args: (next(results), 0.1, None))
    monkeypatch.setattr(
        sys, "argv", ["trial", str(tmp_path), "--port", "1", "--server-log", "unused"]
    )
    trial.main()
    full, regions = map(json.loads, capsys.readouterr().out.splitlines())
    assert full["scores"] is None
    assert regions["scores"]["labels_found"] == 2
    assert regions["scores"]["exact_numbers"] == 1
    assert regions["partial_native_plus_regions"]["duplicate_labels"] == 1
