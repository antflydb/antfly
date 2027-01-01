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


def recall_at_cutoffs(distance, eligible, ranked, cutoffs):
    """Credit equivalent ties, without replacing strictly closer neighbors."""
    # Boolean indexing makes a copy. Partition it once, then sort only the
    # largest requested prefix so every smaller cutoff shares the same work.
    candidates = distance[eligible]
    limit = max(cutoffs)
    candidates.partition(limit - 1)
    top = np.sort(candidates[:limit])
    scores = {}
    for k in cutoffs:
        cutoff = top[k - 1]
        # All strictly closer neighbors are in the prefix, even for a tie
        # that extends beyond the largest cutoff.
        strict = np.count_nonzero(top[:k] < cutoff)
        selected = ranked[:k]
        scores[k] = (
            np.count_nonzero(selected < cutoff)
            + min(k - strict, np.count_nonzero(selected == cutoff))
        ) / k
    return scores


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
        if not np.isfinite(ranked).all():
            raise ValueError("invalid reference distance")
        inversions += int(np.any(np.maximum.accumulate(ranked) - ranked > 1e-6))
        query_scores = recall_at_cutoffs(distances, eligible, ranked, cutoffs)
        for k in cutoffs:
            scores[k].append(query_scores[k])
    return {
        "queries": len(questions),
        "inverted_lists": inversions,
        "recall": {str(k): float(np.mean(v)) for k, v in scores.items()},
    }


def frozen_queries(corpus, judgments_path):
    questions = [
        q
        for q in json.loads((corpus / "queries.json").read_text())
        if q["phase"] == "after-schema-change"
    ]
    if len(questions) != 408:
        raise ValueError("expected 408 queries")
    identity = hashlib.sha256()
    for path in (corpus / "manifest.json", judgments_path):
        identity.update(hashlib.sha256(path.read_bytes()).digest())
    return questions, identity.hexdigest()


def _requests(questions, table, post):
    from functools import partial

    from passage_serving_plan import serving_inputs

    if not isinstance(table, str) or not table or not callable(post):
        raise ValueError("invalid active table or transport")

    def request(tenant, payload):
        status, body = post(tenant, payload)
        if status != 200:
            return status, {}
        (response,) = body["responses"]
        return status, response

    for q in questions:
        vector, predicates = serving_inputs(q)
        payload = json.dumps(
            {
                "table": table,
                "limit": 100,
                "fields": ["page", "tenant"],
                "filter_query": predicates,
                "embeddings": {"vec": vector},
            },
            allow_nan=False,
            separators=(",", ":"),
        ).encode()
        yield (
            hashlib.sha256(payload).hexdigest(),
            partial(request, q["tenant"], payload),
        )


def _reference(corpus, workload, reference_path):
    questions, identity = frozen_queries(corpus, workload / "judgments.json")
    with np.load(reference_path, allow_pickle=False) as ref:
        if ref["identity"].item() != identity:
            raise ValueError("different manifest or judgments")
        if [fingerprint(q) for q in questions] != ref["query_keys"].tolist():
            raise ValueError("different frozen questions")
        return questions, dict(ref)


def _score_control(ref, questions, control):
    scores = audit(ref, questions, control)
    if scores["inverted_lists"]:
        raise ValueError("control ordering contradicts source distances")
    return scores


def capture_control(corpus, workload, reference_path, control_path, table, post):
    """Use a separate, untimed four-bit server. Save only audited projections."""
    questions, ref = _reference(corpus, workload, reference_path)
    control = []
    for q, (digest, call) in zip(
        questions, _requests(questions, table, post), strict=True
    ):
        status, response = call()
        if status != 200 or response["status"] != 200:
            raise ValueError("failed control query")
        hits = [
            {
                "_id": hit["_id"],
                "_source": {key: hit["_source"][key] for key in ("tenant", "page")},
            }
            for hit in response["hits"]["hits"]
        ]
        control.append(
            {
                "id": q["id"],
                "reference_identity": ref["identity"].item(),
                "request_sha256": digest,
                "hits": hits,
            }
        )
    scores = _score_control(ref, questions, control)
    with os.fdopen(
        os.open(control_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w"
    ) as stream:
        for row in control:
            print(json.dumps(row, separators=(",", ":")), file=stream)
    return scores


def bind_frozen(corpus, workload, reference_path, control_path, table, post):
    """Freeze the replay before timing, without querying the timed server.

    post(tenant, encoded_body) selects that tenant's credential and returns
    the outer status and decoded response.
    """
    from passage_frozen import FrozenReads

    questions, ref = _reference(corpus, workload, reference_path)
    with control_path.open() as stream:
        control = list(map(json.loads, stream))
    scores = _score_control(ref, questions, control)
    entries = []
    for q, row, (digest, call) in zip(
        questions, control, _requests(questions, table, post), strict=True
    ):
        if row["reference_identity"] != ref["identity"].item():
            raise ValueError("control used a different reference")
        if row["request_sha256"] != digest:
            raise ValueError("changed serving request")
        expected = [(h["_id"], h["_source"]["page"]) for h in row["hits"]]
        entries.append((call, q["tenant"], expected))
    return FrozenReads(entries), scores


def audit_replacement(
    rows, questions, judgments, arms, expected_rows, cutoffs=(10, 100), block=4096
):
    """Score multiple search efforts against one streamed, filtered B corpus.

    A passage ID identifies a chunk. Multiple different chunks may point to
    the same page. Never score a page-deduplicated ranking as an ANN result.
    """
    if not arms or not questions or not cutoffs or min(cutoffs) < 1:
        raise ValueError("empty comparison")
    depth = max(cutoffs)
    dimension = len(questions[0]["b"])
    queries = unit([q["b"] for q in questions], dimension)
    ids = [q["id"] for q in questions]
    if len(set(ids)) != len(ids):
        raise ValueError("duplicate query")
    scopes = list(dict.fromkeys(map(scope, questions)))
    slots = [[i for i, q in enumerate(questions) if scope(q) == s] for s in scopes]
    documents = [set() for _ in scopes]
    # The top k retain the strict count at the cutoff, even when a tie
    # spans multiple source blocks. Keep distances for returned IDs only.
    best = np.full((len(questions), depth), np.inf, dtype=np.float32)
    wanted = {}
    rankings = {}
    for name, results in arms.items():
        rankings[name] = []
        for i, (q, result) in enumerate(zip(questions, results, strict=True)):
            hits = result["hits"]
            if result["id"] != q["id"] or len(hits) != depth:
                raise ValueError("missing or mismatched hits")
            ranking = [h["_id"] for h in hits]
            if len(set(ranking)) != depth:
                raise ValueError("duplicate chunk")
            rankings[name].append(ranking)
            for hit in hits:
                page = hit["_source"]["page"]
                # A chunk identifies one source page across all arms and queries.
                expected, positions = wanted.setdefault(hit["_id"], (page, set()))
                if page != expected:
                    raise ValueError("mismatched page")
                positions.add(i)
    found = {}
    count = 0
    for batch in batched(rows, block):
        source = unit([row["b"] for row in batch], dimension)
        distances = (1.0 - queries @ source.T).astype(np.float32)
        eligible = np.zeros((len(scopes), len(batch)), dtype=bool)
        for pos, row in enumerate(batch):
            page = row["page"]
            views = dict(row["views"], public={})
            count += len(views)
            for j, (tenant, key, value) in enumerate(scopes):
                if tenant in views and (key is None or views[tenant].get(key) == value):
                    eligible[j, pos] = True
                    documents[j].add(page.rsplit("#page=", 1)[0])
            for tenant in views:
                digest = hashlib.sha256(
                    (tenant + "\0" + row["id"]).encode()
                ).hexdigest()
                match = wanted.get(digest)
                if match is None:
                    continue
                if match[0] != page:
                    raise ValueError("mismatched page")
                for i in match[1]:
                    j = scopes.index(scope(questions[i]))
                    if tenant != questions[i]["tenant"] or not eligible[j, pos]:
                        raise ValueError("ineligible passage")
                    if (i, digest) in found:
                        raise ValueError("duplicate source passage")
                    found[i, digest] = distances[i, pos]
        for accepted, group in zip(eligible, slots, strict=True):
            if accepted.any():
                merged = np.concatenate(
                    (best[group], distances[np.ix_(group, accepted)]), axis=1
                )
                merged.partition(depth - 1, axis=1)
                best[group] = merged[:, :depth]
    if count != expected_rows or not np.isfinite(best).all():
        raise ValueError("incomplete corpus or insufficient eligible neighbors")
    for j, group in enumerate(slots):
        for i in group:
            if documents[j] != set(judgments[ids[i]]["eligible"]):
                raise ValueError("source filters disagree with judgments")
    best.sort(axis=1)
    report = {}
    for name, results in rankings.items():
        scores = {k: [] for k in cutoffs}
        inversions = 0
        for i, ranking in enumerate(results):
            try:
                d = np.array([found[i, digest] for digest in ranking])
            except KeyError:
                raise ValueError("missing passage or mismatched page") from None
            inversions += int(np.any(np.maximum.accumulate(d) - d > 1e-6))
            for k in cutoffs:
                cutoff = best[i, k - 1]
                tied = k - np.count_nonzero(best[i] < cutoff)
                matched = np.count_nonzero(d[:k] < cutoff)
                matched += min(tied, np.count_nonzero(d[:k] == cutoff))
                scores[k].append(matched / k)
        report[name] = {
            "queries": len(questions),
            "inversions": inversions,
            "recall": {str(k): float(np.mean(v)) for k, v in scores.items()},
        }
    return report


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
    judgments_path = args.workload / "judgments.json"
    questions, identity = frozen_queries(args.corpus, judgments_path)
    if args.results:
        with (
            np.load(args.reference, allow_pickle=False) as ref,
            args.results.open() as stream,
        ):
            if ref["identity"].item() != identity:
                raise ValueError("different manifest or judgments")
            print(json.dumps(audit(dict(ref), questions, map(json.loads, stream))))
        return
    judgments = json.loads(judgments_path.read_text())
    ref = build(source_rows(args.corpus), questions, judgments, 118524)
    ref["identity"] = identity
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
