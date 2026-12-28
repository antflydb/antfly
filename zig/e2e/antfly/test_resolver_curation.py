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

"""Resolver curation admission, owner progress, and namespace routes over HTTP."""

import time
from urllib.parse import quote
from uuid import uuid4

import pytest
import requests
from helpers import read_committed_document, wait_until
from test_backup_restore import both_replication_backends
from test_backup_restore import three_by_three_backup_cluster as _cluster_fixture

three_by_three_backup_cluster = _cluster_fixture

# Server ownership is dynamic/direct, outside static fixture inference.
pytestmark = pytest.mark.e2e_resource("antfly_process")


def _entity_progress(api, table, key, *, prefix=""):
    """Observe each consumer through the bounded, revision-fenced public API."""
    initial_path = (
        f"{prefix}/tables/{table}/entities/{quote(key, safe='')}/progress?limit=1"
    )
    path = initial_path
    deadline = time.monotonic() + 10.0
    results = []
    seen = set()
    while True:
        try:
            page = api.get(path)
        except requests.HTTPError as error:
            response = error.response
            if response is None or response.status_code != 409:
                raise
            try:
                detail = response.json()
            except ValueError:
                raise error
            remaining = deadline - time.monotonic()
            if (
                not isinstance(detail, dict)
                or detail.get("error") != "CatalogGenerationChanged"
                or detail.get("retryable") is not True
                or remaining <= 0
            ):
                raise
            # A changed revision invalidates the entire paginated snapshot.
            # Never combine earlier pages with the next generation's results.
            results.clear()
            seen.clear()
            path = initial_path
            time.sleep(min(0.05, remaining))
            if time.monotonic() >= deadline:
                raise
            continue
        assert len(page["results"]) <= 1, page
        for row in page["results"]:
            identity = (row["source_table"], row["resolver"], row["key_template"])
            assert identity not in seen, page
            seen.add(identity)
            results.append(row)
        cursor = page.get("next_cursor")
        assert page["complete"] == (cursor is None), page
        if cursor is None:
            return results
        path = path.partition("&cursor=")[0] + "&cursor=" + quote(cursor, safe="")


def test_entity_progress_discards_partial_snapshot_on_catalog_change(monkeypatch):
    before = {"source_table": "notes", "resolver": "concepts", "key_template": "a"}
    after = {**before, "applied": True}
    neighbor = {**after, "key_template": "b"}
    response = requests.Response()
    response.status_code = 409
    response._content = b'{"error":"CatalogGenerationChanged","retryable":true}'
    conflict = requests.HTTPError(response=response)
    pages = iter(
        [
            {"results": [before], "next_cursor": "old", "complete": False},
            conflict,
            {"results": [after], "next_cursor": "new", "complete": False},
            {"results": [neighbor], "complete": True},
        ]
    )

    class Api:
        def __init__(self):
            self.paths = []

        def get(self, path):
            self.paths.append(path)
            page = next(pages)
            if isinstance(page, Exception):
                raise page
            return page

    api = Api()
    monkeypatch.setattr(time, "sleep", lambda _: None)
    assert _entity_progress(api, "entities", "concept/a") == [after, neighbor]
    assert api.paths[0] == api.paths[2]
    assert api.paths[1] == api.paths[0] + "&cursor=old"
    assert api.paths[3] == api.paths[0] + "&cursor=new"


def test_entity_curation_namespace_wait_and_resolver_routes(stateful_api):
    _assert_entity_curation(stateful_api)


@both_replication_backends
def test_distributed_entity_curation_survives_cold_majorities(
    three_by_three_backup_cluster, replicated_api
):
    try:
        _assert_entity_curation(replicated_api, cluster=three_by_three_backup_cluster)
    except (AssertionError, requests.RequestException) as exc:
        raise AssertionError(
            f"{exc}\n{three_by_three_backup_cluster.debug_logs()}"
        ) from exc


def _concept_graph(destination):
    return {
        "type": "graph",
        "source": {
            "artifact": "kg",
            "format": "extraction_graph",
            "mention_edge_type": "mentions",
        },
        "artifact": {
            "name": "kg",
            "kind": "asset",
            "source": {"type": "field", "value": "kg"},
            "content_type": "application/json",
        },
        "edge_types": [{"name": "mentions"}],
        "resolvers": [
            {
                "name": "concepts",
                "table": destination,
                "promote": False,
                "source_artifact": "kg",
                "resolution_artifact": "resolved",
                "key_template": "concept/{{uslug _entity.text}}",
            }
        ],
    }


@both_replication_backends
def test_distributed_resolver_local_policy_survives_cold_majorities(
    three_by_three_backup_cluster, replicated_api
):
    cluster = three_by_three_backup_cluster
    api = replicated_api
    suffix = uuid4().hex[:8]
    destination = f"local_entities_{suffix}"
    api.create_table(destination)
    prefixes = ("", "/databases/default/namespaces/public")
    sources = [f"local_notes_{i}_{suffix}" for i in range(2)]
    wait = {"timeout_ms": 5000}
    alpha = {"text": "Alpha", "label": "concept"}
    noise = {"text": "Noise", "label": "concept"}
    for source, prefix in zip(sources, prefixes, strict=True):
        api.create_table(source, indexes={"knowledge": _concept_graph(destination)})
        path = f"{prefix}/tables/{source}/resolvers/concepts"
        redirect = api.post(
            path + "/redirects",
            {
                "from": "concept/alpha",
                "to": "concept/beta",
                "expected_revision": 0,
                "wait": wait,
            },
        )
        assert redirect["changed"] and redirect["revision"] == 1, redirect
        suppress = {"keys": ["concept/noise"], "expected_revision": 1, "wait": wait}
        result = api.post(path + "/suppressions", suppress)
        assert result["changed"] and result["revision"] == 2, result

    cluster.restart_cold_majority(metadata=True)
    cluster.restart_cold_majority(metadata=False)
    api = type(api)(api.s, cluster.data_api_urls[1], None)
    for source, prefix in zip(sources, reversed(prefixes), strict=True):
        path = f"{prefix}/tables/{source}/resolvers/concepts"
        assert api.post(path + ":render", alpha)["key"] == "concept/beta"
        assert api.post(path + ":render", noise)["suppressed"]
        preview = api.post(
            path + ":resolve",
            {"extraction": {"entities": [{"id": "a", **alpha}]}},
        )
        assert preview["resolution"]["entities"][0]["doc_ref"]["key"] == "concept/beta"
        for revision, (kind, key) in enumerate(
            (("redirects", "concept/alpha"), ("suppressions", "concept/noise")), start=2
        ):
            url = f"{path}/{kind}/{quote(key, safe='')}"
            stale = api._request("DELETE", url, {"expected_revision": revision - 1})
            assert stale.status_code == 409, stale.text
            deleted = api._request(
                "DELETE", url, {"expected_revision": revision, "wait": wait}
            )
            deleted.raise_for_status()
            assert deleted.json()["revision"] == revision + 1, deleted.text
        assert api.post(path + ":render", alpha)["key"] == "concept/alpha"
        assert not api.post(path + ":render", noise)["suppressed"]
        api._request(
            "DELETE", f"{prefix}/tables/{source}/indexes/knowledge"
        ).raise_for_status()
        removed = api._request("DELETE", path)
        removed.raise_for_status()
        assert removed.json()["changed"], removed.text


def _assert_entity_curation(api, *, cluster=None):
    suffix = uuid4().hex[:8]
    destination = f"curation_entities_{suffix}"
    sources = [f"curation_notes_{suffix}", f"curation_memory_{suffix}"]
    api.create_table(destination)
    graph = _concept_graph(destination)
    for source in sources:
        api.create_table(source, indexes={"knowledge": graph})
    # Generated query adapters must reach the shared pagination/filter parser
    # through both table aliases, without changing resolver policy revisions.
    proposals = f"/tables/{destination}/curation/proposals"
    scope = "/databases/default/namespaces/public"
    proposed = {
        api.post(prefix + proposals, {"action": "suppress", "key": key})["id"]
        for prefix, key in (
            ("", "concept/proposed-one"),
            (scope, "concept/proposed-two"),
        )
    }
    for path in (proposals, f"/databases/default/namespaces/public{proposals}"):
        query = "?state=open&action=suppress&limit=1"
        first = api.get(path + query)
        assert len(first["proposals"]) == 1, first
        assert first.get("next_cursor"), first
        second = api.get(path + query + "&cursor=" + first["next_cursor"])
        assert len(second["proposals"]) == 1, second
        assert not second.get("next_cursor"), second
        assert {first["proposals"][0]["id"], second["proposals"][0]["id"]} == proposed
        assert api.get(path + "?state=rejected&limit=1")["proposals"] == []
        assert api.get(path + "?state=open&action=merge&limit=1")["proposals"] == []
    # Main also checks a single open proposal later in this flow. Close these
    # pagination fixtures so both checks own their expected proposal set.
    for proposal_id in proposed:
        rejected = api.post(f"{scope}{proposals}/{proposal_id}:reject", {})
        assert rejected["changed"] and rejected["proposal"]["state"] == "rejected"
        replay = api.post(f"{proposals}/{proposal_id}:reject", {})
        assert not replay["changed"] and replay["proposal"] == rejected["proposal"]
    key = quote("concept/alpha", safe="")
    entity = f"/tables/{destination}/entities/{key}"

    def correct(action, revision, *, subject="concept/alpha", prefix="", **options):
        target = f"{prefix}/tables/{destination}/entities/{quote(subject, safe='')}"
        response = api._request(
            "POST", f"{target}:{action}", {"wait": {"timeout_ms": 5000}, **options}
        )
        response.raise_for_status()
        result = response.json()
        assert result["complete"], result
        assert [ns["revision"] for ns in result["namespaces"]] == [revision], result
        if cluster is None or result["applied"]:
            assert result["applied"] and response.status_code == 200, result
            return result

        # A 202 acknowledges the correction. Observe all consumers of this
        # revision through the paginated progress API without resubmitting it.
        assert response.status_code == 202 and result["progress_url"], result
        deadline = time.monotonic() + 30
        while True:
            progress = _entity_progress(api, destination, subject)
            assert len(progress) == len(sources), progress
            assert all(row["revision"] == revision for row in progress), progress
            if all(row["applied"] for row in progress):
                return result
            assert time.monotonic() < deadline, f"{action} stalled: {progress!r}"
            time.sleep(0.25)

    merged = correct("merge", 1, into="concept/beta")
    # Destination-owned policy is metadata, never an index or public config.
    assert "_resolver_namespaces" not in str(api.get_table(destination))
    assert "_resolver_namespaces" not in str(api.get(f"/tables/{destination}/indexes"))
    # Admission reports namespaces once; source observations are paginated.
    assert merged["results"] == [], merged
    assert len(merged["namespaces"]) == 1, merged
    assert merged["namespaces"][0]["revision"] == 1, merged
    progress = _entity_progress(api, destination, "concept/alpha")
    assert len(progress) == 2, progress
    assert all(row["applied"] and row["revision"] == 1 for row in progress), progress
    mention = {"text": "Alpha", "label": "concept"}
    for source in sources:
        rendered = api.post(f"/tables/{source}/resolvers/concepts:render", mention)
        assert rendered["key"] == "concept/beta"
    correct("unmerge", 2, pin_distinct=True)
    suppressed = correct("suppress", 3)
    for source in sources:
        assert api.post(f"/tables/{source}/resolvers/concepts:render", mention)[
            "suppressed"
        ]
    assert suppressed["atomicity"] == "namespace"
    # A consumer created after the correction inherits it before its first row.
    late = f"curation_late_{suffix}"
    api.create_table(late, indexes={"knowledge": graph})
    sources.append(late)
    late_state = api.post(f"/tables/{late}/resolvers/concepts:render", mention)
    assert late_state["suppressed"], late_state
    redirects = api.get(entity + "/redirects")
    assert redirects["atomicity"] == "namespace"
    assert len(redirects["results"]) == 1
    correct("unsuppress", 4)
    for source in sources:
        resolver = f"/tables/{source}/resolvers/concepts"
        state = api.get(resolver)
        assert state["revision"] == 4 and state["progress"]["applied"], state
        scoped = api.get(f"/databases/default/namespaces/public{resolver}")
        assert scoped["revision"] == 4 and scoped["progress"]["applied"], scoped
        assert api.get(resolver + "/reviews?limit=1")["reviews"] == []
        preview = api.post(
            resolver + ":resolve",
            {
                "extraction": {
                    "entities": [{"id": "a", "text": "Alpha", "label": "concept"}]
                }
            },
        )
        assert preview["resolution"]["entities"][0]["doc_ref"]["key"] == "concept/alpha"
    resolver = f"/tables/{sources[0]}/resolvers/concepts"
    # Once adopted, source resources are views; corrections use the destination.
    rejected = api._request(
        "POST", resolver + "/redirects", {"from": "concept/zeta", "to": "concept/eta"}
    )
    assert rejected.status_code == 409, rejected.text
    correct("merge", 5, subject="concept/zeta", into="concept/eta")
    decision = correct("unmerge", 6, subject="concept/zeta", pin_distinct=True)
    assert decision["changed"], decision
    assert api.get(resolver + "/redirects")["redirects"] == []

    proposals = f"/tables/{destination}/curation/proposals"
    authorization = f"/tables/{sources[0]}/destination-authorization"
    authorized = api._request("POST", authorization)
    authorized.raise_for_status()
    assert authorized.json() == {"table": sources[0], "status": "authorized"}
    proposed = api.post(proposals, {"action": "suppress", "key": "concept/alpha"})
    if cluster is not None:
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        api = type(api)(api.s, cluster.data_api_urls[1], None)

    repeated = api._request("POST", authorization)
    repeated.raise_for_status()
    assert repeated.json() == authorized.json()

    def recovered_reviews(path):
        # Catalog reads can recover before the data group assigns its worker.
        response = api._request("GET", path + "/reviews?limit=1")
        if response.status_code == 503:
            assert response.json()["retryable"] is True, response.text
            return None
        response.raise_for_status()
        return response.json()

    for prefix in ("", "/databases/default/namespaces/public"):
        route = prefix + proposals
        page = api.get(route + "?state=open&action=suppress&limit=1")
        assert [item["id"] for item in page["proposals"]] == [proposed["id"]]
        assert api.get(f"{route}/{proposed['id']}") == proposed
        assert "_resolver_namespaces" not in str(
            api.get(f"{prefix}/tables/{destination}/indexes")
        )
        progress = _entity_progress(api, destination, "concept/alpha", prefix=prefix)
        assert len(progress) == len(sources)
        assert all(row["revision"] == 6 for row in progress), progress
        recovered = api.get(prefix + entity + "/redirects")["results"]
        assert len(recovered) == 1 and recovered[0]["revision"] == 6, recovered
        assert recovered[0]["canonical_key"] == "concept/alpha"
        listing = api.get(f"{prefix}/tables/{sources[0]}/resolvers")["resolvers"]
        assert len(listing) == 1 and listing[0]["revision"] == 6, listing
        assert api.get(prefix + resolver + "/suppressions")["revision"] == 6
        reviews = wait_until(
            lambda path=prefix + resolver: recovered_reviews(path),
            timeout_s=30,
            interval_s=0.25,
        )
        assert reviews is not None and reviews["reviews"] == [], reviews
        assert api.get(prefix + resolver + "/redirects")["redirects"] == []
        assert api.get(route + "?state=accepted&limit=1")["proposals"] == []
        invalid = api._request("GET", route + "?limit=0")
        assert invalid.status_code == 400, invalid.text

    # Repeat the same decision through the other table address.
    # The decision and its namespace revision must advance together exactly once.
    decision_path = f"{proposals}/{proposed['id']}"
    scoped = "/databases/default/namespaces/public"
    accepted = api.post(scoped + decision_path + ":accept", {})
    assert accepted["changed"] and accepted["proposal"]["state"] == "accepted"
    replayed = api.post(decision_path + ":accept", {})
    assert not replayed["changed"] and replayed["proposal"] == accepted["proposal"]
    rejected = api._request("POST", scoped + decision_path + ":reject", {})
    assert rejected.status_code == 409, rejected.text
    assert api.get(decision_path) == accepted["proposal"]
    for source in sources:
        path = f"{scoped}/tables/{source}/resolvers/concepts"
        assert api.get(path)["revision"] == 7
        assert api.post(path + ":render", mention)["suppressed"]

    # Exercise the recovered namespace through its qualified address and
    # verify the same revision and effective policy via the short address.
    correct("unsuppress", 8, prefix=scope)
    correct("merge", 9, subject="concept/gamma", into="concept/delta", prefix=scope)
    correct("unmerge", 10, subject="concept/gamma", prefix=scope)
    correct("distinct", 11, subject="concept/gamma", into="concept/delta", prefix=scope)
    correct("distinct", 12, subject="concept/epsilon", into="concept/theta")
    correct("suppress", 13, prefix=scope)
    for source in sources:
        path = f"/tables/{source}/resolvers/concepts"
        assert api.get(path)["revision"] == 13
        assert api.post(path + ":render", mention)["suppressed"]


@pytest.mark.parametrize("raft", [False, True], ids=["standalone", "raft"])
@pytest.mark.parametrize("promote", [False, True], ids=["resolution", "promotion"])
def test_curator_review_decisions_survive_restart(request, monkeypatch, raft, promote):
    if raft:
        monkeypatch.setenv("ANTFLY_E2E_STATEFUL_RAFT", "1")
    _assert_review_decisions(request.getfixturevalue("stateful_api"), promote)


@both_replication_backends
@pytest.mark.parametrize("promote", [False, True], ids=["resolution", "promotion"])
def test_distributed_curator_review_decisions_survive_restart(
    three_by_three_backup_cluster, replicated_api, promote
):
    _assert_review_decisions(
        replicated_api, promote, cluster=three_by_three_backup_cluster
    )


def _assert_review_decisions(api, promote, *, cluster=None):
    import json

    from helpers import wait_until

    logs = cluster.debug_logs if cluster is not None else api.debug_logs
    suffix = uuid4().hex[:8]
    destination, source = f"review_entities_{suffix}", f"review_sources_{suffix}"
    api.create_table(destination)
    read_committed_document(
        api, f"/tables/{destination}/documents/concept%2Falpha", 404
    )
    api.batch_write(
        destination,
        inserts={
            "concept/alpha": {
                "canonical_name": "Alpha",
                "label": "concept",
            }
        },
        sync_level="full_index",
    )
    api.create_table(
        source,
        indexes={
            "knowledge": {
                "type": "graph",
                "source": {
                    "artifact": "kg",
                    "format": "extraction_graph",
                    "mention_edge_type": "mentions",
                },
                "edge_types": [{"name": "mentions"}],
                "artifact": {
                    "name": "kg",
                    "kind": "asset",
                    "source": {"type": "field", "value": "kg"},
                    "content_type": "application/json",
                },
                "resolvers": [
                    {
                        "name": "concepts",
                        "table": destination,
                        "promote": promote,
                        "config_generation": 1,
                        "source_artifact": "kg",
                        "resolution_artifact": "resolved",
                        "key_template": "concept/{{uslug _entity.text}}",
                        "candidate_search": "exact_key",
                        "scorer": {
                            "comparisons": [],
                            "combine": {"bias": 1.0},
                            "decision": {"match": 0.95, "review": 0.6},
                        },
                    }
                ],
            }
        },
    )
    resolver = f"/tables/{source}/resolvers/concepts"
    read_committed_document(api, f"/tables/{source}/documents/doc-0", 404)

    def resolver_ready():
        shards = api.get(resolver)["progress"]["shards"]
        return bool(shards) and all(
            row["available"] and row["fresh"] and row["config_generation"] >= 1
            for row in shards
        )

    assert wait_until(resolver_ready, timeout_s=30, interval_s=0.1), api.get(resolver)

    def all_reviews():
        items = []
        path = resolver + "/reviews"
        while True:
            page = api.get(path)
            items.extend(page["reviews"])
            cursor = page.get("next_cursor")
            if cursor is None:
                return items
            # Pages bound physical scan work and may contain no reviews while
            # retaining a cursor, particularly after prior reviews settle.
            path = resolver + "/reviews?cursor=" + quote(cursor, safe="")

    last_sequence = 0
    # Reuse the same owner after each publication: initial startup can resolve
    # before ordered producer authority is active and conceal output-read bugs.
    for index in range(3):
        api.batch_write(
            source,
            inserts={
                f"doc-{index}": {
                    "kg": json.dumps(
                        {
                            "entities": [
                                {"id": "e0", "label": "concept", "text": "Alpha"}
                            ]
                        }
                    )
                }
            },
            sync_level="full_index",
        )
        reviews = []

        def pending_review(reviews=reviews):
            reviews[:] = all_reviews()
            return bool(reviews)

        assert wait_until(pending_review, timeout_s=30, interval_s=0.1), logs()[-16000:]
        review_id = quote(reviews[0]["id"], safe="")
        accepted = api.post(
            ("/databases/default/namespaces/public" if index == 1 else "")
            + resolver
            + "/reviews/"
            + review_id,
            {"decision": "suppressed", "wait": {"timeout_ms": 5000}},
        )
        assert accepted["replay_sequence_kind"] == "source_journal", accepted
        assert accepted["replay_sequence"] > last_sequence, accepted
        last_sequence = accepted["replay_sequence"]

        # The operation is durable even when its bounded HTTP observation
        # returns 202. Await the exact journal cut on detached workers rather
        # than assuming Raft, replay and catalog reads finish in five seconds.
        def decision_applied(accepted=accepted):
            progress = api.get(resolver)["progress"]
            return bool(progress["shards"]) and all(
                row["available"]
                and row["fresh"]
                and row["resolution"]["applied_sequence"] >= accepted["replay_sequence"]
                and (
                    not promote
                    or row["promotion"]["applied_sequence"]
                    >= accepted["replay_sequence"]
                )
                for row in progress["shards"]
            )

        assert accepted["applied"] or wait_until(
            decision_applied, timeout_s=30, interval_s=0.1
        ), json.dumps({"accepted": accepted, "resolver": api.get(resolver)}) + logs()
        assert all_reviews() == []
    if cluster is None:
        api.restart_server()
    else:
        cluster.restart_cold_majority(metadata=True)
        cluster.restart_cold_majority(metadata=False)
        api = type(api)(api.s, cluster.data_api_urls[1], None)

        # A cold quorum may have no elected leader or assigned worker yet.
        # Retry only the observation, never the decision or an incorrect value.
        def recovered_reviews():
            try:
                return all_reviews()
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != 503:
                    raise
                return None

        recovered = wait_until(
            recovered_reviews, timeout_s=40, ready_when=lambda value: value is not None
        )
        assert recovered == [], (recovered, logs()[-16000:])
        return
    assert all_reviews() == []


@pytest.mark.parametrize("raft", [False, True], ids=["standalone", "raft"])
def test_namespace_rejects_incompatible_consumer_without_blocking_metadata(
    request, monkeypatch, raft
):
    import requests

    if raft:
        monkeypatch.setenv("ANTFLY_E2E_STATEFUL_RAFT", "1")
    api = request.getfixturevalue("stateful_api")
    suffix = uuid4().hex[:8]
    destination, source = f"alias_entities_{suffix}", f"alias_source_{suffix}"
    api.create_table(destination)
    graph = {
        "type": "graph",
        "source": {
            "artifact": "kg",
            "format": "extraction_graph",
            "mention_edge_type": "mentions",
        },
        "artifact": {
            "name": "kg",
            "kind": "asset",
            "source": {"type": "field", "value": "kg"},
            "content_type": "application/json",
        },
        "edge_types": [{"name": "mentions"}],
        "resolvers": [
            {
                "name": "concepts",
                "table": destination,
                "promote": False,
                "source_artifact": "kg",
                "resolution_artifact": "resolved",
                "key_template": "concept/{{uslug _entity.text}}",
            }
        ],
    }
    api.create_table(source, indexes={"knowledge": graph})
    entity = f"/tables/{destination}/entities/{quote('concept/a', safe='')}"
    merged = api.post(
        entity + ":merge", {"into": "concept/b", "wait": {"timeout_ms": 5000}}
    )
    assert merged["applied"], merged
    # The projected create must also publish its logical catalog binding and
    # certify the inherited definition in both metadata implementations.
    late = f"alias_late_{suffix}"
    api.create_table(late, indexes={"knowledge": graph})
    rendered = api.post(
        f"/tables/{late}/resolvers/concepts:render", {"text": "A", "label": "concept"}
    )
    assert rendered["key"] == "concept/b", rendered
    graph["resolvers"][0]["aliases"] = [{"key": "concept/b", "target": "concept/a"}]
    with pytest.raises(requests.HTTPError) as rejected:
        api.create_table(f"alias_rejected_{suffix}", indexes={"knowledge": graph})
    rejected_response = rejected.value.response
    assert rejected_response.status_code == 409, (
        rejected_response.status_code,
        rejected_response.text,
        api.debug_logs(),
    )
    assert "outcome is unknown" not in rejected_response.text, (
        rejected_response.text,
        api.debug_logs(),
    )
    api.create_table(f"alias_healthy_{suffix}")
    assert api.get(entity + "/redirects")["results"][0]["canonical_key"] == "concept/b"
    if api.supports_restart:
        api.restart_server()
        api.create_table(f"alias_after_restart_{suffix}")
        assert (
            api.get(entity + "/redirects")["results"][0]["canonical_key"] == "concept/b"
        )


@pytest.mark.parametrize("raft", [False, True], ids=["standalone", "raft"])
@pytest.mark.parametrize("policy", ["legacy", "inline", "adopted-inline"])
def test_entity_merge_adopts_matching_local_policy(request, monkeypatch, raft, policy):
    import copy

    if raft:
        monkeypatch.setenv("ANTFLY_E2E_STATEFUL_RAFT", "1")
    api = request.getfixturevalue("stateful_api")
    suffix = uuid4().hex[:8]
    destination, first, second = (
        f"adopt_entities_{suffix}",
        f"adopt_first_{suffix}",
        f"adopt_second_{suffix}",
    )
    api.create_table(destination)
    graph = {
        "type": "graph",
        "source": {
            "artifact": "kg",
            "format": "extraction_graph",
            "mention_edge_type": "mentions",
        },
        "artifact": {
            "name": "kg",
            "kind": "asset",
            "source": {"type": "field", "value": "kg"},
            "content_type": "application/json",
        },
        "edge_types": [{"name": "mentions"}],
        "resolvers": [
            {
                "name": "concepts",
                "table": destination,
                "promote": False,
                "source_artifact": "kg",
                "resolution_artifact": "resolved",
                "key_template": "concept/{{uslug _entity.text}}",
            }
        ],
    }
    first_graph = copy.deepcopy(graph)
    if policy != "legacy":
        first_graph["resolvers"][0]["aliases"] = [
            {"key": "concept/a", "target": "concept/b"}
        ]
    api.create_table(first, indexes={"knowledge": first_graph})
    api.create_table(second, indexes={"knowledge": graph})
    wait = {"timeout_ms": 5000}
    if policy == "legacy":
        local = api.post(
            f"/tables/{first}/resolvers/concepts/redirects",
            {"from": "concept/a", "to": "concept/b", "wait": wait},
        )
        assert local["applied"], local
    elif policy == "adopted-inline":
        adopted = api.post(
            f"/tables/{destination}/entities/{quote('concept/noise', safe='')}:suppress",
            {"wait": wait},
        )
        assert adopted["applied"], adopted
    entity = f"/tables/{destination}/entities/{quote('concept/a', safe='')}:merge"
    merged = api.post(entity, {"into": "concept/b", "wait": wait})
    assert merged["changed"] and merged["applied"], merged
    assert merged["results"] == [], merged
    assert len(merged["namespaces"]) == 1, merged
    revision = merged["namespaces"][0]["revision"]
    assert revision == (1 if policy == "inline" else 2), merged
    progress = _entity_progress(api, destination, "concept/a")
    assert len(progress) == 2, progress
    assert all(row["applied"] and row["revision"] == revision for row in progress), (
        progress
    )
    for source_name in (first, second):
        rendered = api.post(
            f"/tables/{source_name}/resolvers/concepts:render",
            {"text": "A", "label": "concept"},
        )
        assert rendered["key"] == "concept/b", rendered
    resolved = api.post(
        f"/tables/{second}/resolvers/concepts:resolve",
        {"extraction": {"entities": []}},
    )
    assert resolved["resolution"]["entities"] == [], resolved
    # Once authority is published, retries do not create another revision.
    retried = api.post(entity, {"into": "concept/b", "wait": wait})
    assert not retried["changed"] and retried["applied"], retried
    assert retried["metadata_commit"] is None, retried
    assert all(row["revision"] == revision for row in retried["results"]), retried
    if api.supports_restart:
        api.restart_server()
        for source_name in (first, second):
            rendered = api.post(
                f"/tables/{source_name}/resolvers/concepts:render",
                {"text": "A", "label": "concept"},
            )
            assert rendered["key"] == "concept/b", rendered


@pytest.mark.parametrize("action", ["merge", "suppress"])
@pytest.mark.parametrize("raft", [False, True], ids=["standalone", "raft"])
def test_runtime_entity_curation_preserves_future_promotion(
    request, monkeypatch, action, raft
):
    """Curation before any destination row exists must retain a usable sink."""
    import json

    from helpers import wait_until

    if raft:
        monkeypatch.setenv("ANTFLY_E2E_STATEFUL_RAFT", "1")
    api = request.getfixturevalue("stateful_api")
    suffix = uuid4().hex[:8]
    destination, source = f"live_entities_{suffix}", f"live_notes_{suffix}"
    api.create_table(destination)
    api.create_table(
        source,
        indexes={
            "knowledge": {
                "type": "graph",
                "source": {
                    "artifact": "kg",
                    "format": "extraction_graph",
                    "mention_edge_type": "mentions",
                },
                "artifact": {
                    "name": "kg",
                    "kind": "asset",
                    "source": {"type": "field", "value": "kg"},
                    "content_type": "application/json",
                },
                "edge_types": [{"name": "mentions"}],
                "resolvers": [
                    {
                        "name": "concepts",
                        "table": destination,
                        "source_artifact": "kg",
                        "resolution_artifact": "resolved",
                        "key_template": "concept/{{uslug _entity.text}}",
                    }
                ],
            }
        },
    )
    path = f"/tables/{destination}/entities/{quote('concept/alpha', safe='')}:{action}"
    decision = api.post(
        path,
        {
            "wait": {"timeout_ms": 5000},
            **({"into": "concept/canonical"} if action == "merge" else {}),
        },
    )
    assert decision["complete"] and decision["applied"], decision
    for i in range(2):
        api.batch_write(
            source,
            inserts={
                f"note-{i}": {
                    "kg": {
                        "entities": [
                            {"id": "a", "text": "Alpha", "label": "concept"},
                            {"id": "b", "text": f"Healthy {i}", "label": "concept"},
                        ]
                    }
                }
            },
            sync_level="write",
        )
        expected = {f"concept/healthy_{n}" for n in range(i + 1)}
        if action == "merge":
            expected.add("concept/canonical")

        def promoted(expected=expected):
            response = api.query_table(
                destination, {"query": {"match_all": {}}, "limit": 20}
            )
            hits = response["responses"][0]["hits"]["hits"]
            ids = {hit["_id"] for hit in hits}
            return expected <= ids and "concept/alpha" not in ids

        assert wait_until(promoted, timeout_s=60), (
            json.dumps(api.get(f"/tables/{source}/resolvers/concepts"), sort_keys=True)
            + "\n"
            + api.debug_logs()[-16000:]
        )
    assert (
        "promotion catch-up failed: EntityCurationUnavailable"
        not in api._server.debug_logs()
    )

    # Table qualification is accepted by server and embedded traversal. A bare
    # incoming key always names the source table, even for a foreign resolver.
    def traversal(start, deduplicate=True):
        return api._request(
            "POST",
            f"/tables/{source}/query",
            {
                "graph_queries": {
                    "incoming": {
                        "index": "knowledge",
                        "traverse": {
                            "start": start,
                            "direction": "in",
                            "edge_types": ["mentions"],
                            "max_depth": 1,
                            "include_paths": True,
                            "deduplicate_nodes": deduplicate,
                        },
                    }
                }
            },
        )

    seed = "concept/canonical" if action == "merge" else "concept/healthy_0"
    for start in ({"keys": [seed]}, {"identities": [{"key": seed}]}):
        bare = traversal(start)
        assert bare.ok, bare.text
        assert not bare.json()["responses"][0]["graph_results"]["incoming"]["nodes"]
    qualified = {"identities": [{"table": destination, "key": seed}]}
    # A valid incoming query must not be blamed for a later query's rejection
    # when the error crosses an independently compiled archive.
    for invalid_params, reason in (
        (
            {"start": qualified, "deduplicate_nodes": False},
            "deduplicate_nodes_must_be_true",
        ),
    ):
        mixed = api._request(
            "POST",
            f"/tables/{source}/query",
            {
                "graph_queries": {
                    "valid": {
                        "index": "knowledge",
                        "traverse": {
                            "start": qualified,
                            "direction": "in",
                            "max_depth": 1,
                        },
                    },
                    "invalid": {
                        "index": "knowledge",
                        "traverse": {
                            "direction": "in",
                            "max_depth": 1,
                            **invalid_params,
                        },
                    },
                }
            },
        )
        if mixed.ok and reason == "deduplicate_nodes_must_be_true":
            # An unauthenticated complete single-group snapshot can retain
            # per-seed paths locally. Only coordinator admission rejects it.
            results = mixed.json()["responses"][0]["graph_results"]
            assert "valid" in results and "invalid" in results, mixed.text
            continue
        assert mixed.status_code == 422, mixed.text
        assert mixed.json()["operation"] == "invalid", mixed.text
        assert mixed.json()["reason"] == reason, mixed.text

    expected_nodes = {"note-0", "note-1"} if action == "merge" else {"note-0"}

    last_graph = None

    def graph_published():
        nonlocal last_graph
        # Entity promotion and graph publication are independent consumers.
        # A write-level acknowledgement plus promoted rows does not fence graph
        # visibility, particularly with independently applied Raft publications.
        reached = traversal(qualified)
        assert reached.ok, reached.text
        last_graph = reached.json()
        nodes = last_graph["responses"][0]["graph_results"]["incoming"]["nodes"]
        for node in nodes:
            assert node["path"][0]["table"] == destination
        return nodes if {node["key"] for node in nodes} == expected_nodes else None

    assert wait_until(graph_published, timeout_s=30), (
        json.dumps(
            {
                "last_query": last_graph,
                "index": api.get(f"/tables/{source}/indexes/knowledge"),
            },
            sort_keys=True,
        )
        + "\n"
        + api.debug_logs()[-16000:]
    )
    multiple_seeds = {"identities": list(qualified["identities"])}
    expected_paths = [(seed, "note-0")]
    if action == "merge":
        multiple_seeds["identities"].append(
            {"table": destination, "key": "concept/healthy_0"}
        )
        expected_paths += [(seed, "note-1"), ("concept/healthy_0", "note-0")]
    no_dedup = traversal(multiple_seeds, False)
    if no_dedup.status_code == 422:
        # A coordinator cannot retain per-seed paths through its deduplicated
        # frontier. Report that constraint, never reject the incoming direction.
        assert no_dedup.json()["reason"] == "deduplicate_nodes_must_be_true", (
            no_dedup.text
        )
    else:
        # Complete local execution supports this shape. Verify both paths to
        # the shared document survive rather than silently deduplicating them.
        assert no_dedup.ok, no_dedup.text
        nodes = no_dedup.json()["responses"][0]["graph_results"]["incoming"]["nodes"]
        assert sorted(
            (node["path"][0]["key"], node["key"]) for node in nodes
        ) == sorted(expected_paths), nodes

    # Re-resolution must refresh accepted graph projections without a new
    # foreground write or another provider invocation.
    edited = api.post(
        f"/tables/{destination}/entities/{quote('concept/healthy_0', safe='')}:merge",
        {"into": "concept/healthy_1", "wait": {"timeout_ms": 5000}},
    )
    assert edited["complete"], edited
    assert wait_until(
        lambda: api.get(f"/tables/{source}/resolvers/concepts")["progress"]["applied"],
        timeout_s=60,
    ), api.get(f"/tables/{source}/resolvers/concepts")

    def refreshed():
        response = traversal(
            {"identities": [{"table": destination, "key": "concept/healthy_1"}]}
        )
        assert response.ok, response.text
        nodes = response.json()["responses"][0]["graph_results"]["incoming"]["nodes"]
        return {node["key"] for node in nodes} == {"note-0", "note-1"}

    assert wait_until(refreshed, timeout_s=30), api.debug_logs()[-16000:]

    def graph_complete():
        status = api.get(f"/tables/{source}/indexes/knowledge")["status"]
        return status["milestones"]["complete"]["reached"]

    assert wait_until(graph_complete, timeout_s=30), api.get(
        f"/tables/{source}/indexes/knowledge"
    )


def test_retired_resolver_requires_explicit_namespace_migration(stateful_api):
    _assert_retired_resolver(stateful_api)


@both_replication_backends
@pytest.mark.parametrize("scoped", [False, True])
def test_distributed_retired_resolver_requires_explicit_namespace_migration(
    three_by_three_backup_cluster, replicated_api, scoped
):
    _assert_retired_resolver(
        replicated_api, cluster=three_by_three_backup_cluster, scoped=scoped
    )


def _assert_retired_resolver(api, *, cluster=None, scoped=False):
    suffix = uuid4().hex[:8]
    destination = f"namespace_entities_{suffix}"
    source = f"namespace_docs_{suffix}"
    api.create_table(destination)
    resolver = {
        "name": "entities",
        "table": destination,
        "source_artifact": "kg",
        "resolution_artifact": "resolved",
        "key_template": "entity/{{ slug _entity.text }}",
    }
    graph = {
        "type": "graph",
        "artifact": {
            "name": "kg",
            "kind": "asset",
            "source": {"type": "field", "value": "kg"},
            "content_type": "application/json",
        },
        "source": {
            "artifact": "kg",
            "format": "extraction_relation",
            "path": "$.relations[*]",
            "mention_edge_type": "mentions",
        },
        "edge_types": [{"name": "mentions"}, {"name": "uses"}],
        "resolvers": [resolver],
    }
    api.create_table(source, indexes={"knowledge": graph})
    path = f"/tables/{source}/indexes/knowledge"
    extraction = {
        "entities": [
            {"label": "company", "text": "Juniper", "score": 0.9},
            {"label": "product", "text": "Ledger", "score": 0.9},
        ],
        "relations": [
            {
                "type": "uses",
                "source": {"entity_index": 0},
                "target": {"entity_index": 1},
                "score": 0.9,
            }
        ],
    }
    if cluster is not None:
        read_committed_document(api, f"/tables/{source}/documents/note", 404)
    api.post(f"/tables/{source}/batch", {"inserts": {"note": {"kg": extraction}}})

    gateways = (
        [api]
        if cluster is None
        else [type(api)(api.s, url, None) for url in cluster.data_api_urls]
    )

    def wait_for_graph(prefix):
        traversal = {
            "index": "knowledge",
            "traverse": {
                "start": {"keys": ["note"]},
                "direction": "out",
                "max_depth": 1,
            },
        }
        expected = {
            prefix + "/juniper",
            ("entity" if prefix == "entity" else "product") + "/ledger",
        }
        observations = {}
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            for index, gateway in enumerate(gateways):
                # An observing gateway can still have the catalog cut between
                # DELETE and POST. Only poll reads during propagation.
                try:
                    detail = gateway._request("GET", path)
                except (requests.ConnectionError, requests.Timeout) as exc:
                    if cluster is None:
                        raise
                    cluster.assert_processes_alive()
                    observations[index] = {"detail": str(exc)}
                    continue
                if cluster is not None and detail.status_code in (404, 503):
                    observations[index] = {"detail": detail.status_code}
                    continue
                detail.raise_for_status()
                status = detail.json()["status"]
                observations[index] = {
                    key: status.get(key)
                    for key in (
                        "total_edges",
                        "rebuilding",
                        "readiness_state",
                        "pending_reasons",
                        "replay_applied_sequence",
                        "replay_target_sequence",
                    )
                }
                if (
                    status["total_edges"] != 3
                    or status["rebuilding"]
                    or status["readiness_state"] != "ready"
                ):
                    continue
                try:
                    reply = gateway._request(
                        "POST",
                        f"/tables/{source}/query",
                        {"limit": 0, "graph_queries": {"n": traversal}},
                    )
                except (requests.ConnectionError, requests.Timeout) as exc:
                    if cluster is None:
                        raise
                    cluster.assert_processes_alive()
                    observations[index]["query"] = str(exc)
                    continue
                if cluster is not None and reply.status_code == 503:
                    observations[index]["query"] = reply.text[:200]
                    continue
                if not reply.ok:
                    logs = cluster.debug_logs() if cluster is not None else ""
                    pytest.fail(
                        f"Graph query failed on gateway {index} for {prefix} "
                        f"({reply.status_code}): {reply.text[:512]}\n{observations}\n{logs}"
                    )
                nodes = reply.json()["responses"][0]["graph_results"]["n"]["nodes"]
                observations[index]["keys"] = {node["key"] for node in nodes}
            if observations and all(
                row.get("keys") == expected for row in observations.values()
            ):
                return
            time.sleep(0.25)
        logs = cluster.debug_logs() if cluster is not None else ""
        pytest.fail(f"Graph did not converge for {prefix}: {observations}\n{logs}")

    wait_for_graph("entity")
    api._request("DELETE", path).raise_for_status()
    resolver["key_template"] = "{{ lower _entity.label }}/{{ slug _entity.text }}"
    conflict = api._request("POST", path, graph)
    assert conflict.status_code == 409, conflict.text
    assert conflict.json()["error"] == "resolver_namespace_conflict"
    assert {"name": "entities"} in conflict.json()["resolvers"]
    assert ":namespace" in conflict.json()["message"]
    scope = "/databases/default/namespaces/public" if scoped else ""
    migration = api.post(
        f"{scope}/tables/{source}/resolvers/entities:namespace",
        {
            "table": destination,
            "key_template": resolver["key_template"],
            "reset_merges": True,
        },
    )
    assert migration["changed"]
    assert api._request("POST", path, graph).status_code == 201
    wait_for_graph("company")
    if cluster is not None:
        # Reopen every local projection before any explicit reprocessing
        # can recreate the edges or advance a missing build checkpoint.
        cluster.restart_cold_majority(metadata=False, voters=(0, 1, 2))
        wait_for_graph("company")

    artifact = f"/tables/{source}/documents/note/artifacts/resolved"

    def read_resolution(url):
        def observe():
            response = api._request("GET", url)
            if cluster is not None and response.status_code == 503:
                problem = response.json()
                if (
                    problem.get("code") == "storage_read_temporarily_unavailable"
                    and problem.get("retryable") is True
                ):
                    return None
            assert response.status_code == 200, response.text
            return response

        response = wait_until(
            observe, timeout_s=30, ready_when=lambda result: result is not None
        )
        assert response is not None, f"Resolution artifact unavailable at {url}"
        return response.json()["resolution"]["entities"]

    records = read_resolution(artifact)
    assert {item["doc_ref"]["key"] for item in records} == {
        "company/juniper",
        "product/ledger",
    }
    assert all("decision" in item and "confidence" in item for item in records)
    assert read_resolution(artifact + "?detail=raw") == records
    # Acceptance alone can hide a per-document failure in the range result.
    for gateway in gateways:
        single = gateway._request("POST", f"{artifact}/reprocess", {})
        assert single.status_code == 202, single.text
        assert single.json()["reprocess"] == "triggered"
        if cluster is not None:
            assert single.json()["accepted_sequence"] > 0, single.text
        response = gateway._request(
            "POST", f"/tables/{source}/artifacts/resolved/reprocess", {"limit": 10}
        )
        assert response.status_code == 202, (
            response.text,
            cluster.debug_logs() if cluster is not None else "",
        )
        result = response.json()
        assert result["scanned"] == result["reprocessed"] == 1, result
        assert result["failed"] == 0 and not result["failures"], result
    wait_for_graph("company")

    # Keep the job handle on its coordinating API. That coordinator must
    # route the actual shard work even when it has no projection worker.
    coordinator = gateways[-1]
    jobs = f"/tables/{source}/artifacts/resolved/reprocess-jobs"
    queued = coordinator.post(jobs, {"limit": 1, "advance": False})
    assert queued["phase"] == "queued"
    job = f"{jobs}/{queued['job_id']}"
    assert coordinator.get(job)["scanned"] == 0
    completed = coordinator.post(job + "/advance", {})
    assert completed["phase"] == "succeeded", completed
    assert completed["reprocessed"] == completed["scanned"] == 1, completed
    assert completed["failed"] == 0, completed
    assert coordinator.post(job + "/advance", {}) == completed

    cancelled = coordinator.post(jobs, {"limit": 1, "advance": False})
    assert cancelled["job_id"] != queued["job_id"]
    job = f"{jobs}/{cancelled['job_id']}"
    stopped = coordinator.post(job + "/cancel", {})
    assert stopped["phase"] == "cancelled" and stopped["scanned"] == 0
    assert coordinator.post(job + "/advance", {}) == stopped
    assert coordinator.get(job) == stopped

    api.post(
        f"/tables/{source}/batch",
        {
            "inserts": {f"replay/{key}": {"kg": extraction} for key in "abc"},
            "sync_level": "full_index",
        },
    )
    queued = coordinator.post(
        jobs,
        {"from_key": "replay/0", "to_key": "replay/z", "limit": 1, "advance": False},
    )
    job = f"{jobs}/{queued['job_id']}"
    for scanned, key in enumerate("abc", 1):
        deadline = time.monotonic() + 15
        while True:
            response = coordinator._request("POST", job + "/advance", {})
            assert response.status_code == 202, (response.text, coordinator.get(job))
            page = response.json()
            if page["scanned"] != scanned - 1:
                break
            assert page["phase"] == "queued" and page["pending_shards"] == 1, page
            assert time.monotonic() < deadline, page
            time.sleep(0.1)
        assert page["scanned"] == page["reprocessed"] == scanned, page
        assert page["failed"] == 0, page
        if scanned < 3:
            assert page["phase"] == "queued" and page["pending_shards"] == 1, page
            assert page["next_key"] == f"replay/{key}", page
    assert page["phase"] == "succeeded" and page["pending_shards"] == 0, page
    assert coordinator.post(job + "/advance", {}) == page
