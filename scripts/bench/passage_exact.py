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

"""Private, exhaustive cosine reference for the frozen page-image serving table.

Keep the compressed reference on the benchmark host. It contains scoped
membership and source page identifiers. Only aggregate scores may leave.
"""

import argparse
import hashlib
import json
import os
from itertools import batched
from pathlib import Path

import numpy as np


def scope(q):
    tenant = q["tenant"]
    if tenant == "public":
        return tenant, None, None
    f = q["filter"]
    if (
        tenant not in ("archive", "audit")
        or set(f) != {"field", "equals"}
        or f["field"] not in {"review_band", "collection_code", "retention_years"}
        or f["equals"] is None
    ):
        raise ValueError("unsupported filter")
    return tenant, f["field"], f["equals"]


def unit(values, dimension):
    matrix = np.asarray(values, dtype=np.float32).astype(np.float64)
    if matrix.ndim != 2 or matrix.shape[1] != dimension:
        raise ValueError("invalid dimensions")
    norms = np.linalg.norm(matrix, axis=1)
    if not np.isfinite(norms).all() or (norms == 0).any():
        raise ValueError("invalid cosine vector")
    return matrix / norms[:, None]


def fingerprint(q):
    return hashlib.sha256(
        json.dumps([q["id"], scope(q), q["a"]], separators=(",", ":")).encode()
    ).hexdigest()


def build(rows, questions, judgments, count, dimension=768, block=4096):
    if len({q["id"] for q in questions}) != len(questions):
        raise ValueError("repeated question")
    scopes = list(dict.fromkeys(map(scope, questions)))
    vectors = list(dict.fromkeys(tuple(q["a"]) for q in questions))
    queries = unit(vectors, dimension)
    distances = np.empty((len(queries), count), dtype=np.float32)
    members = np.zeros((len(scopes), count), dtype=bool)
    pages = []
    documents = [set() for _ in scopes]
    total = 0
    for batch in batched(rows, block):
        begin = len(pages)
        if begin + len(batch) > count:
            raise ValueError("extra pages")
        for row in batch:
            page = row["page"]
            if (
                row["id"] != page
                or "#page=" not in page
                or not set(row["views"]) <= {"archive", "audit"}
            ):
                raise ValueError("unexpected source identity")
            total += 1 + len(row["views"])
            for i, (tenant, key, value) in enumerate(scopes):
                if tenant == "public" or row["views"].get(tenant, {}).get(key) == value:
                    members[i, len(pages)] = True
                    documents[i].add(page.rsplit("#page=", 1)[0])
            pages.append(page)
        source = unit([row["a"] for row in batch], dimension)
        distances[:, begin : len(pages)] = 1.0 - queries @ source.T
    if len(pages) != count or len(set(pages)) != count:
        raise ValueError("missing or duplicate page")
    for q in questions:
        if documents[scopes.index(scope(q))] != set(judgments[q["id"]]["eligible"]):
            raise ValueError("source filters disagree with judgments")
    return {
        "pages": np.array(pages),
        "members": members,
        "distances": distances,
        "query_keys": np.array([fingerprint(q) for q in questions]),
        "vector_ids": np.array([vectors.index(tuple(q["a"])) for q in questions]),
        "scope_ids": np.array([scopes.index(scope(q)) for q in questions]),
        "rows": total,
    }


def recall(distance, eligible, returned, k):
    """Credit equivalent ties, without replacing strictly closer neighbors."""
    cutoff = np.partition(distance[eligible], k - 1)[k - 1]
    strict = np.count_nonzero(distance[eligible] < cutoff)
    selected = distance[returned[:k]]
    return (
        np.count_nonzero(selected < cutoff)
        + min(k - strict, np.count_nonzero(selected == cutoff))
    ) / k


def audit(reference, questions, results, cutoffs=(10, 100)):
    """Check private ordered hit lists from an untimed run in frozen order."""
    if [fingerprint(q) for q in questions] != reference["query_keys"].tolist():
        raise ValueError("different frozen questions")
    positions = {page: i for i, page in enumerate(reference["pages"].tolist())}
    scores = {k: [] for k in cutoffs}
    inversions = 0
    for slot, (q, row) in enumerate(zip(questions, results, strict=True)):
        tenant = q["tenant"]
        if row["id"] != q["id"] or len(row["hits"]) != max(cutoffs):
            raise ValueError("missing or mismatched hits")
        eligible = reference["members"][reference["scope_ids"][slot]]
        distances = reference["distances"][reference["vector_ids"][slot]]
        indices = []
        for hit in row["hits"]:
            page = hit["_source"]["page"]
            i = positions.get(page)
            if (
                hit["_source"]["tenant"] != tenant
                or i is None
                or not eligible[i]
                or hit["_id"]
                != hashlib.sha256((tenant + "\0" + page).encode()).hexdigest()
            ):
                raise ValueError("scope or projection violation")
            indices.append(i)
        if len(set(indices)) != len(indices):
            raise ValueError("duplicate hit")
        ranked = distances[indices]
        inversions += int(np.any(np.maximum.accumulate(ranked) - ranked > 1e-6))
        for k in cutoffs:
            scores[k].append(recall(distances, eligible, indices, k))
    return {
        "queries": len(questions),
        "inverted_lists": inversions,
        "recall": {str(k): float(np.mean(v)) for k, v in scores.items()},
    }


def source_rows(root):
    for path in sorted((root / "a" / "documents").glob("*.jsonl")):
        with path.open() as stream:
            yield from map(json.loads, stream)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("corpus", type=Path)
    parser.add_argument("workload", type=Path)
    parser.add_argument("reference", type=Path)
    parser.add_argument("--results", type=Path)
    args = parser.parse_args()
    questions = [
        q
        for q in json.loads((args.corpus / "queries.json").read_text())
        if q["phase"] == "after-schema-change"
    ]
    if len(questions) != 408:
        raise ValueError("expected 408 queries")
    judgments_path = args.workload / "judgments.json"
    identity = hashlib.sha256()
    for path in (args.corpus / "manifest.json", judgments_path):
        identity.update(hashlib.sha256(path.read_bytes()).digest())
    if args.results:
        with (
            np.load(args.reference, allow_pickle=False) as ref,
            args.results.open() as stream,
        ):
            if ref["identity"].item() != identity.hexdigest():
                raise ValueError("different manifest or judgments")
            print(json.dumps(audit(dict(ref), questions, map(json.loads, stream))))
        return
    judgments = json.loads(judgments_path.read_text())
    ref = build(source_rows(args.corpus), questions, judgments, 118524)
    ref["identity"] = identity.hexdigest()
    if ref["rows"] != 290936:
        raise ValueError("incorrect scoped row count")
    with os.fdopen(
        os.open(args.reference, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
    ) as f:
        np.savez_compressed(f, **ref)
    print(
        json.dumps(
            {
                "queries": len(questions),
                "rows": ref["rows"],
                "pages": len(ref["pages"]),
                "scopes": len(ref["members"]),
                "vectors": len(ref["distances"]),
            }
        )
    )


if __name__ == "__main__":
    main()
