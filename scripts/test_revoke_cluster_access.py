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

"""Exercise plan binding, safe retries and closed failure of coordinator revocation."""

from types import SimpleNamespace
from unittest.mock import Mock
import pytest
from revoke_cluster_access import reconcile

PEERS = ["https://one.example", "https://two.example"]
USER = "reader"


class Cluster:
    def __init__(self):
        self.stamps = {peer: hex(i)[2:] * 80 for i, peer in enumerate(PEERS, 1)}
        self.grants = {peer: ["reader"] for peer in PEERS}
        self.fail_at = None
        self.edits = []

    def get(self, url, *, allow_redirects, timeout):
        assert not allow_redirects and timeout > 0
        peer, tail = url.split("/auth/v1/users/")
        assert tail in (USER, USER + "/roles", USER + "/permissions")
        body = {"username": USER} if tail == USER else self.grants[peer]
        return SimpleNamespace(
            status_code=200,
            headers={"X-Antfly-Policy-Stamp": self.stamps[peer]},
            json=lambda: body,
        )

    def delete(self, url, *, params, headers, allow_redirects, timeout):
        assert not allow_redirects and timeout > 0
        peer, _ = url.split("/auth/v1/users/")
        assert headers == {"X-Antfly-If-Policy-Stamp": self.stamps[peer]}
        self.edits.append((peer, params))
        if self.fail_at == peer:
            return SimpleNamespace(status_code=412)
        self.grants[peer] = []
        self.stamps[peer] = self.stamps[peer][:64] + "f" * 16
        return SimpleNamespace(status_code=204)


@pytest.mark.parametrize(
    "bad",
    [
        "http://one.example",
        "https://one.example@two.example",
        "https://one.example/redirect",
        "https://one.example?q=something",
        "https://one.example#ignored",
    ],
)
def test_unsafe_inventory_rejected_before_authentication(bad):
    client = Mock()
    with pytest.raises(ValueError):
        reconcile(client, [PEERS[0], bad], USER, role="reader")
    client.get.assert_not_called()


@pytest.mark.parametrize("change", ["user", "boot", "policy", "alias", "legacy"])
def test_all_preflight_before_any_edit(change):
    cluster = Cluster()
    plan = reconcile(cluster, PEERS, USER, role="reader")
    cluster.stamps[PEERS[-1]] = {
        "user": "a" * 32 + "2" * 48,
        "boot": "2" * 32 + "b" * 32 + "2" * 16,
        "policy": "2" * 64 + "e" * 16,
        "alias": "1" * 80,
        "legacy": "",
    }[change]
    with pytest.raises(ValueError):
        reconcile(cluster, PEERS, USER, role="reader", plan=plan)
    assert not cluster.edits


def test_partial_resume_never_regrants_or_redeletes():
    cluster = Cluster()
    plan = reconcile(cluster, PEERS, USER, role="reader")
    cluster.fail_at = PEERS[1]
    with pytest.raises(ValueError, match="incomplete"):
        reconcile(cluster, PEERS, USER, role="reader", plan=plan)
    cluster.fail_at = None
    assert reconcile(cluster, PEERS, USER, role="reader", plan=plan)["verified"]
    assert [peer for peer, _ in cluster.edits] == [PEERS[0], PEERS[1], PEERS[1]]
    cluster.grants[PEERS[0]] = ["reader"]
    with pytest.raises(ValueError, match="stale"):
        reconcile(cluster, PEERS, USER, role="reader", plan=plan)
    assert len(cluster.edits) == 3


def test_scoped_table_and_wildcard_permissions():
    cluster = Cluster()
    scope = {"database": "research", "namespace": "public", "table": "clinical"}
    target = {"resource_type": "table", "table_target": scope}
    cluster.grants = {peer: [target] for peer in PEERS}
    plan = reconcile(cluster, PEERS, USER, **scope)
    cluster.grants[PEERS[-1]].append({"resource_type": "table", "resource": "*"})
    with pytest.raises(ValueError, match="broader"):
        reconcile(cluster, PEERS, USER, **scope, plan=plan)
    assert not cluster.edits
    cluster.grants[PEERS[-1]].pop()
    assert reconcile(cluster, PEERS, USER, **scope, plan=plan)["verified"]
    assert all(params["namespace"] == "public" for _, params in cluster.edits)


@pytest.mark.parametrize("phase", ["plan", "preflight", "verification"])
@pytest.mark.parametrize("scope", [{"role": "reader"}, {"table": "orders"}])
def test_slow_peer_does_not_hide_an_earlier_coordinator_change(phase, scope):
    class InterleavingCluster(Cluster):
        armed = False
        changed = False

        def get(self, url, **kwargs):
            reply = super().get(url, **kwargs)
            if (
                self.armed
                and not self.changed
                and url.startswith(PEERS[-1] + "/")
                and url.endswith(("/roles", "/permissions"))
                and (phase != "verification" or len(self.edits) == len(PEERS))
            ):
                # The first peer has already reported its grants. Change its
                # revision while the final peer is returning its grant list.
                self.changed = True
                self.stamps[PEERS[0]] = self.stamps[PEERS[0]][:64] + "a" * 16
                if phase == "verification":
                    self.grants[PEERS[0]] = [grant]
            return reply

    grant = (
        "reader"
        if "role" in scope
        else {"resource_type": "table", "resource": "orders"}
    )
    cluster = InterleavingCluster()
    cluster.grants = {peer: [grant] for peer in PEERS}
    plan = None if phase == "plan" else reconcile(cluster, PEERS, USER, **scope)
    cluster.armed = True
    with pytest.raises(ValueError, match="unstable authorization"):
        reconcile(cluster, PEERS, USER, **scope, plan=plan)
    assert cluster.changed
    if phase == "verification":
        assert len(cluster.edits) == len(PEERS)
        assert cluster.grants[PEERS[0]] == [grant]
        with pytest.raises(ValueError, match="stale"):
            reconcile(cluster, PEERS, USER, **scope, plan=plan)
        assert len(cluster.edits) == len(PEERS)
    else:
        assert not cluster.edits


@pytest.mark.parametrize("revision", ["unchanged", "older"])
@pytest.mark.parametrize("scope", [{"role": "reader"}, {"table": "orders"}])
def test_removed_assignment_requires_revision_advance_even_on_retry(revision, scope):
    class InconsistentCluster(Cluster):
        def delete(self, url, **kwargs):
            before = self.stamps[PEERS[0]]
            reply = super().delete(url, **kwargs)
            if url.startswith(PEERS[0] + "/"):
                self.stamps[PEERS[0]] = (
                    before if revision == "unchanged" else before[:64] + "0" * 16
                )
            return reply

    cluster = InconsistentCluster()
    if "table" in scope:
        cluster.grants = {
            peer: [{"resource_type": "table", "resource": "orders"}] for peer in PEERS
        }
    plan = reconcile(cluster, PEERS, USER, **scope)
    with pytest.raises(ValueError, match="unverified revocation"):
        reconcile(cluster, PEERS, USER, **scope, plan=plan)
    assert all(not grants for grants in cluster.grants.values())
    with pytest.raises(ValueError, match="stale policy"):
        reconcile(cluster, PEERS, USER, **scope, plan=plan)
    assert len(cluster.edits) == len(PEERS)


def test_retry_accepts_already_absent_grants_with_unchanged_revision():
    cluster = Cluster()
    cluster.grants[PEERS[0]] = []
    plan = reconcile(cluster, PEERS, USER, role="reader")
    for _ in range(2):
        assert reconcile(cluster, PEERS, USER, role="reader", plan=plan)["verified"]
    assert [peer for peer, _ in cluster.edits] == [PEERS[1]]


@pytest.mark.parametrize(
    "change", ["revision", "present", "extra", "version", "result"]
)
def test_invalid_reviewed_plan_cannot_authorize_a_partial_write(change):
    cluster = Cluster()
    cluster.grants[PEERS[-1]] = []
    plan = reconcile(cluster, PEERS, USER, role="reader")
    absent = plan["coordinators"][PEERS[-1]]
    if change == "revision":
        absent["stamp"] = absent["stamp"][:64]
    elif change == "present":
        absent["present"] = 0
    elif change == "extra":
        absent["unknown"] = True
    elif change == "version":
        plan["version"] = True
    else:
        plan["verified"] = True
    with pytest.raises(ValueError):
        reconcile(cluster, PEERS, USER, role="reader", plan=plan)
    assert not cluster.edits
