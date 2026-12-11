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

"""Freeze the DB inputs and source oracle for the standalone filtered search benchmark."""

import argparse
import json
import math
from pathlib import Path


def build(questions, observations, oracle):
    queries = [q for q in questions if q["phase"] == "after-schema-change"]
    rows = {}
    for result in observations:
        if result["warm"]:
            continue
        ordinal = result["ordinal"]
        if (
            type(ordinal) is not int
            or ordinal < 0
            or ordinal >= len(queries)
            or ordinal in rows
        ):
            raise ValueError("invalid or duplicate frozen ordinal")
        q = queries[ordinal]
        digest = oracle[str(ordinal)]
        if (
            result["rank_and_scope_match"] is not True
            or result["ordered_digest"] != digest
        ):
            raise ValueError("reference result differs from the scoped oracle")
        vector = q["a"]
        if len(vector) != 768 or not all(math.isfinite(x) for x in vector):
            raise ValueError("expected a finite 768-dimensional vector")
        tenant = q["tenant"]
        terms = [{"term": {"tenant": tenant}}]
        if tenant != "public":
            field = q["filter"]["field"]
            value = q["filter"]["equals"]
            if field not in {"retention_years", "review_band", "collection_code"}:
                raise ValueError("unrecognized tenant filter")
            if type(value) is int:
                terms.append(
                    {
                        "numeric_range": dict(
                            field=field,
                            min=value,
                            max=value,
                            inclusive_min=True,
                            inclusive_max=True,
                        )
                    }
                )
            elif isinstance(value, str):
                terms.append({"term": {field: value}})
            else:
                raise ValueError("expected an integer or string equality filter")
        rows[ordinal] = dict(
            ordinal=ordinal,
            vector=vector,
            filter=json.dumps({"conjuncts": terms}),
            expected_digest=digest,
            eligible=result["stages"]["native_filter_candidate_count"],
            candidates=result["stages"]["hbc_rerank_candidate_count"],
        )
    if len(rows) != 8 or 0 not in rows or {str(i) for i in rows} != set(oracle):
        raise ValueError("expected the eight source-verified frozen queries")
    return [rows[i] for i in sorted(rows)]


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for arg in ("questions", "receipt", "oracle", "output"):
        parser.add_argument(arg, type=Path)
    args = parser.parse_args()
    with args.receipt.open() as events:
        plan = build(
            json.loads(args.questions.read_text()),
            map(json.loads, events),
            json.loads(args.oracle.read_text()),
        )
    with args.output.open("x") as output:
        json.dump(plan, output, separators=(",", ":"), allow_nan=False)
