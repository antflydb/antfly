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

"""Advance a staged portable table restore and reconcile exactly one native job.

The shared controller owns archive verification, staging and native job
identity. It delegates destination enrollment, fresh authority, serving
placement and cold recovery to each replication family. This module also
implements the quorum-backed adapter. See operation_standby_restore for
the distinct, exclusively owned pre-seed primary.

Use backend raft/quepaxa, operation migrate/restore. Spec fields name absolute
archive (.afe), archive_keyring, antfly and repository paths, archive_sha256,
archive_size, table, backup_id, connection, shards, destination from
replica_destination(cluster), observer_dir, observer_secret and observer_sha256.
The repository must be empty, private, on a protected mounted volume visible to
the target, and reserved to this operation until cold recovery. The operator
keeps its enrolled cluster and authenticated session in serve_replica_observer.
The CLI uses its normal credentials. No credential enters a plan or receipt.

Cancellation is local until the first publication intent. Thereafter the
native metadata job owns the mutation. Reconcile the same identity through
incremental publication, then independently restart the voters and confirm a
fresh replicated cut. No table, repository, archive or key is ever deleted.
"""

import hashlib
import json
import os
import re
import subprocess
import time
from abc import ABC, abstractmethod
from contextlib import closing, contextmanager
from copy import deepcopy
from pathlib import Path
from urllib.parse import urlsplit

from . import operation_control, operation_voter as voter, replica_roster as roster
from .archives import valid_archive_size
from .authority import digest_pinned, pin_executable, pin_file, read_bytes
from .envelope_rotation import read_ring, verification_command
from .evidence import canonical_json_sha256 as digest, remaining_seconds, unique_fields
from .generations import current_generations, root_generation, scratch_identity
from .key_dependency import EnvelopeDependency, archive_ciphers, valid_nonempty_pin
from .native import check_backup_id, native_report
from .operation_observer import SAMPLE_NS, Observer, plan_digest
from .operations import ObservationUnavailable, Step, require
from .replica_directories import table_directories

_OBSERVER = Observer(
    b"antfly/maintenance/replica-restore/v1/",
    max_response_bytes=256 << 10,
    memory_divisor=16,
)
_PATHS = {
    "archive",
    "archive_keyring",
    "antfly",
    "repository",
    "observer_dir",
    "observer_secret",
}
_TERMINAL = {"succeeded", "failed", "cancelled"}
_JOB = re.compile(r"[1-9][0-9]{0,18}")
_COUNTS = (
    "published_table_count",
    "completed_table_count",
    "durability_pending_table_count",
)
# Native jobs are retained for seven days. Never reissue a possibly expired
# idempotency key. An already identified job can still be polled directly.
_RETRY_WINDOW_MS = 6 * 24 * 60 * 60 * 1000


def _key(plan):
    return "replica-" + digest(plan)


def _submitter():
    # The native idempotency namespace includes the principal. A different
    # credential cannot replay a lost POST even with the same key. Basic
    # password rotation preserves its principal. Bearer principals are
    # opaque, so require that credential to remain unchanged until admission.
    token = os.environ.get("ANTFLY_TOKEN")
    user, password = (
        os.environ.get("ANTFLY_USERNAME"),
        os.environ.get("ANTFLY_PASSWORD"),
    )
    if token:
        require(not user and not password, "ambiguous replica submitter")
        return digest(["bearer", token])
    require(user and password, "missing authenticated replica submitter")
    return digest(["basic", user])


def _url(value):
    endpoint = urlsplit(value)
    require(
        endpoint.scheme in ("http", "https")
        and endpoint.hostname
        and (
            endpoint.scheme == "https"
            or endpoint.hostname in ("127.0.0.1", "localhost", "::1")
        )
        and endpoint.username is None
        and endpoint.password is None
        and not endpoint.query
        and not endpoint.fragment
        and endpoint.path in ("", "/"),
        "invalid enrolled endpoint",
    )
    return value


def _roots(cluster):
    return {
        str(node): voter._root(cluster._data_volume(node) / f"data-{node}-replicas")
        for node in cluster.data_node_ids
    }


def _root_ids(roots):
    # Physical mounts may be detached and reopened for the required cold
    # recovery. Bind enrolled root IDs across restarts, and device/inode
    # within each live observation.
    return digest({node: row["root_id"] for node, row in roots.items()})


def _primary(cluster, node):
    setting = f"ANTFLY_{cluster.backend.upper()}_PRIMARY_KEYRING"
    mounted = cluster.voter_primary_keyrings.get(node, cluster.process_env.get(setting))
    require(mounted and Path(mounted).is_absolute(), "missing voter keyring")
    pins = pin_file(mounted)
    # Rotation may retain readers for historical keys. A new restored
    # directory must use the active writer, including its change journal.
    policy, _ = read_ring(pins[-1][0], {}, historical=True)
    require(current_generations(pins), "voter keyring changed")
    return pins, policy


def replica_destination(cluster):
    """Capture a stable identity independent of elections and process IDs."""
    require(
        cluster.backend == cluster.data_backend
        and cluster.backend in ("raft", "quepaxa"),
        "unsupported replica backend",
    )
    nodes = list(range(1, len(cluster.metadata_admin_urls) + 1))
    generation = cluster.voter_generation or ""
    roster.catalog_observers(nodes, cluster.catalog_incarnation, generation)
    roots = _roots(cluster)
    primary = {}
    for node in cluster.data_node_ids:
        _, policy = _primary(cluster, node)
        primary[str(node)] = policy
    require(
        len(roots) >= 3 and len({r["root_id"] for r in roots.values()}) == len(roots),
        "invalid replicated roots",
    )
    return dict(
        backend=cluster.backend,
        cluster=cluster.catalog_incarnation,
        generation=generation,
        catalog=nodes,
        owners=[_url(url) for url in cluster.metadata_admin_urls],
        voters=list(roots),
        roots_sha256=_root_ids(roots),
        primary_sha256=digest(primary),
    )


def _envelopes(cluster, groups, roots, deadline, memory_bytes):
    """Authenticate every restored table and change journal under its own owner."""
    binary = pin_executable(cluster.cli_binary)
    pins = list(binary)
    stores = set()
    receipts = {}
    for node in cluster.data_node_ids:
        ring, policy = _primary(cluster, node)
        pins.extend(ring)
        root = cluster._data_volume(node).resolve(strict=True) / f"data-{node}-replicas"
        for group in sorted(groups):
            pins.extend(pin_file(root / f"group-{group}/table-directory-key.enrolled"))
            for _, path, owner in table_directories(
                cluster.backend, roots[str(node)]["root_id"], group
            ):
                directory = root / path
                envelope = pin_file(directory / "directory.key")
                require(
                    envelope[0][0] == envelope[-1][0]
                    and envelope[0][1][0] == roots[str(node)]["device"],
                    "misplaced table envelope",
                )
                pins.extend(envelope)
                report = native_report(
                    verification_command(binary[-1][0], directory, owner, ring[-1][0]),
                    remaining_seconds(deadline),
                    deadline=deadline,
                    memory_bytes=memory_bytes,
                )
                dependency = EnvelopeDependency.directory_receipt(
                    report, owner=owner, path=directory
                )
                require(
                    dependency.key_reference == policy["id"]
                    and report["store_id"] not in stores
                    and owner not in receipts
                    and digest_pinned(envelope, deadline=deadline) == report["sha256"],
                    "mismatched table envelope",
                )
                stores.add(report["store_id"])
                receipts[owner] = [report["store_id"], report["sha256"]]
    require(receipts and current_generations(pins), "enrollment changed")
    return digest(receipts)


def _public_job(row):
    # In particular, discard backend error text, user data, and the
    # idempotency header. The CLI response and GET use this same projection.
    require(
        _valid_job_id(row["job_id"])
        and row["scope"] == "table"
        and row["phase"] in _TERMINAL | {"queued", "running"}
        and valid_nonempty_pin(row["table_manifest_sha256"])
        and type(row["cancel_requested"]) is bool
        and all(
            type(row[name]) is int and 0 <= row[name] < 2**64
            for name in ("attempt_id", "created_at_ms", "total_table_count", *_COUNTS)
        ),
        "malformed native job",
    )
    return dict(
        job_id=row["job_id"],
        key_sha256=digest(row["idempotency_key"]),
        table_sha256=digest(row["table_name"]),
        backup_sha256=digest(row["backup_id"]),
        scope=row["scope"],
        table_manifest_sha256=row["table_manifest_sha256"],
        phase=row["phase"],
        cancel_requested=row["cancel_requested"],
        attempt_id=row["attempt_id"],
        created_at_ms=row["created_at_ms"],
        total_table_count=row["total_table_count"],
        **{k: row[k] for k in _COUNTS},
    )


def read_report(response, limits, deadline):
    size_limit = min(16 << 20, limits["memory_bytes"] // 8)
    body = bytearray()
    for chunk in response.iter_content(chunk_size=min(size_limit, 65536)):
        operation_control.check()
        remaining_seconds(deadline)
        require(len(body) + len(chunk) <= size_limit, "oversized restore report")
        body.extend(chunk)
    return json.loads(body, object_pairs_hook=unique_fields)


def _live_job(cluster, session, plan, challenge):
    return live_table_job(cluster.metadata_public_urls, session, plan, challenge)


def live_table_job(urls, session, plan, challenge):
    """One authoritative read, possibly one bounded page for a lost POST."""
    job = challenge["job_id"]
    cursor = challenge["cursor"]
    require(job is None or _JOB.fullmatch(job), "invalid restore job ID")
    require(
        cursor is None or re.fullmatch(r"[1-9][0-9]{0,19}", cursor),
        "invalid job cursor",
    )
    limit = min(32, plan["limits"]["max_rows"])
    path = "/restore/jobs" + (f"/{job}" if job else f"?limit={limit}&scope=table")
    if cursor:
        require(not job, "unexpected job cursor")
        path += "&cursor=" + cursor
    for owner, (url, origin) in enumerate(
        zip(
            urls,
            plan["spec"]["destination"]["owners"],
            strict=True,
        ),
        1,
    ):
        public, enrolled = urlsplit(url), urlsplit(origin)
        require(
            (public.scheme, public.hostname, public.port)
            == (enrolled.scheme, enrolled.hostname, enrolled.port)
            and not public.query
            and not public.fragment,
            "unenrolled metadata reader",
        )
        deadline = challenge["deadline"] / 1e9
        timeout = operation_control.request_timeout(2, deadline)
        try:
            response = session.get(
                url + path,
                timeout=timeout,
                allow_redirects=False,
                stream=True,
            )
        except OSError:
            continue
        with closing(response):
            if (
                response.status_code == 503
                or response.headers.get("X-Antfly-Metadata-Not-Leader", "").lower()
                == "true"
            ):
                continue
            require(response.status_code == 200, "replica job unavailable")
            payload = read_report(response, plan["limits"], deadline)
        if job:
            return owner, _public_job(payload), None
        rows = payload["jobs"]
        require(type(rows) is list and len(rows) <= limit, "invalid job page")
        matches = [row for row in rows if row.get("idempotency_key") == _key(plan)]
        require(len(matches) <= 1, "ambiguous job admission")
        next_cursor = payload.get("next_cursor")
        require(
            next_cursor is None
            or (
                re.fullmatch("[1-9][0-9]{0,19}", next_cursor)
                and int(next_cursor) < (int(cursor) if cursor else 2**64)
            ),
            "invalid job cursor",
        )
        return (
            owner,
            _public_job(matches[0]) if matches else None,
            next_cursor,
        )
    raise ValueError("no metadata admission owner")


def _capture(cluster, session, plan, challenge, quepaxa_samples):
    spec = plan["spec"]
    dest = replica_destination(cluster)
    require(
        dest == spec["destination"] and dest["backend"] == plan["backend"],
        "target replaced",
    )
    roots = _roots(cluster)
    if challenge["phase"] != "retire":
        # The authenticated bundle is expanded only into the operator's
        # enrolled scratch volume. No source mount is required on cold open.
        workspace = Path(cluster.process_env["TMPDIR"]).resolve(strict=True)
        repository = Path(spec["repository"])
        require(
            repository.resolve(strict=True) == repository
            and repository != workspace
            and repository.is_relative_to(workspace)
            and repository.stat().st_dev == workspace.stat().st_dev
            and all(
                not repository.is_relative_to(
                    cluster._data_volume(node).resolve(strict=True)
                    / f"data-{node}-replicas"
                )
                for node in cluster.data_node_ids
            )
            and os.path.samefile(cluster.cli_binary, spec["antfly"]),
            "staging outside approved volume or binary changed",
        )
    processes = voter._processes(cluster, None)
    nodes = dest["catalog"]
    if cluster.backend == "raft":
        statuses = cluster.metadata_statuses(
            request_timeout_s=operation_control.request_timeout(
                2, challenge["deadline"] / 1e9
            )
        )
        require(
            roster.raft_catalog_caught_up(statuses, nodes, dest["cluster"], 1),
            "unstable metadata quorum",
        )
        first = statuses[0]
        catalog = dict(
            index=min(r["metadata_raft_applied_index"] for r in statuses),
            term=first["metadata_raft_term"],
            leader=first["metadata_raft_leader_id"],
        )
    else:
        require(callable(quepaxa_samples), "missing QuePaxa catalog reader")
        index, prefix = roster.quepaxa_catalog_cut(
            quepaxa_samples(cluster, dest["cluster"]),
            nodes,
            dest["cluster"],
            dest["generation"],
        )
        catalog = dict(index=index, prefix=prefix)
    owner = job = cursor = ready = None
    if challenge["phase"] in ("publish", "retire"):
        owner, job, cursor = _live_job(cluster, session, plan, challenge)
    if job and job["phase"] == "succeeded" and challenge["job_id"]:
        topology = cluster.fully_replicated_topology(
            spec["table"], shard_count=spec["shards"]
        )
        require(topology is not None, "pending replica recovery")
        table, groups = topology
        voters = dest["voters"]
        roster_plan = {
            str(g): dict(voters=voters, quorum=len(voters) // 2 + 1)
            for g in sorted(groups)
        }
        sample = voter.capture_voters(
            cluster,
            roster_plan,
            quepaxa_samples=quepaxa_samples,
            timeout=min(3, remaining_seconds(challenge["deadline"] / 1e9)),
        )
        require(
            sample["processes"] == processes
            and sample["roots"] == roots
            and _root_ids(roots) == dest["roots_sha256"],
            "voters changed during verification",
        )
        ready = dict(
            table_id=table,
            groups=sorted(groups),
            placement_sha256=digest(sample["placement"]),
            reports_sha256=digest(sample["reports"]),
            envelopes_sha256=_envelopes(
                cluster,
                groups,
                roots,
                challenge["deadline"] / 1e9,
                plan["limits"]["memory_bytes"],
            ),
            processes=processes,
        )
    elif (
        job is None
        and not challenge["job_id"]
        and cursor is None
        and challenge["phase"] != "cancel"
    ):
        # The destination must be unused before the first admission. A
        # resumed metadata job may already have installed the table name.
        snapshots = cluster.metadata_snapshots(
            request_timeout_s=operation_control.request_timeout(
                2, challenge["deadline"] / 1e9
            ),
            annotate_names=challenge["phase"] != "publish",
        )
        require(
            len(snapshots) == len(nodes) and all(snapshots), "missing metadata snapshot"
        )
        reporters = set()
        for snapshot in snapshots:
            roster._require_catalog_identity(snapshot, dest["cluster"])
            require(
                not any(
                    t.get("logical_name", t.get("name")) == spec["table"]
                    for t in snapshot["tables"]
                ),
                "restore target already exists",
            )
            heartbeat, _ = voter._live(
                snapshot["stores"], {}, roots, None, cluster.backend
            )
            reporters.add(tuple(sorted((n, r[0]) for n, r in heartbeat.items())))
        require(len(reporters) == 1, "mixed voter reporters")
    require(
        replica_destination(cluster) == dest
        and _roots(cluster) == roots
        and voter._processes(cluster, None) == processes,
        "changed replica identity",
    )
    return dict(
        destination_sha256=digest(dest),
        catalog=catalog,
        owner=owner,
        job=job,
        cursor=cursor,
        ready=ready,
    )


def serve_replica_observer(
    cluster, session, plan, *, quepaxa_samples=None, observation_error=None
):
    """Only read via the operator's enrolled cluster, never a URL from a challenge."""
    approved = deepcopy(plan)
    return _OBSERVER.serve(
        approved,
        lambda challenge: _capture(
            cluster, session, approved, challenge, quepaxa_samples
        ),
        observation_error=observation_error,
    )


def _has_staging(repository):
    with os.scandir(repository) as entries:
        return next(entries, None) is not None


class _Fence:
    def __init__(self, pins):
        self.pins = pins
        self.submission = None
        self.cancel_stage = None

    def check(self):
        require(current_generations(self.pins), "replica inputs changed")
        if self.cancel_stage is not None:
            # Adding the first file or removing the last during receipt sync
            # changes the evidence even if the repository inode stays the same.
            # Recheck only occupancy, without walking or cleaning the tree.
            repository, retained = self.cancel_stage
            require(
                _has_staging(repository) == retained,
                "replica staging changed during cancellation",
            )
        if self.submission is not None:
            verified_ms, cutoff_ns = self.submission
            if time.monotonic_ns() >= cutoff_ns:
                raise ObservationUnavailable("expired restore admission")
            require(
                0 <= time.time_ns() // 1_000_000 - verified_ms < _RETRY_WINDOW_MS,
                "unsafe native admission retry",
            )


class StagedTableRestoreAdapter(ABC):
    """Only a concrete, enrolled replication family may authorize publication."""

    incremental_publish = True
    backends = ()

    @abstractmethod
    def _validate_destination(self):
        """Reject unrecognized plan fields and unsupported deployments."""

    @abstractmethod
    def describe(self):
        """Describe enrollment, dependencies and recovery prerequisites."""

    @abstractmethod
    def _check_authority(self, ctx, data, row):
        """Validate the fresh authority cut before accepting any observations."""

    @abstractmethod
    def _can_submit(self, row):
        """Check the sole authority to issue a native job if one is missing."""

    @abstractmethod
    def _ready(self, ready):
        """Validate and commit the recovered placement and key dependencies."""

    @abstractmethod
    def retire(self, ctx, data):
        """Confirm a new observation after a real cold reopen."""

    def _placement_details(self, ready):
        return {}

    def __init__(self, plan, *, observe=None):
        self.approved = digest(plan)
        self.backend = plan["backend"]
        self.operation = plan["operation"]
        self.key = _key(plan)
        self.observe = observe
        spec = self.spec = deepcopy(plan["spec"])
        require(
            self.backend in self.backends
            and self.operation in ("migrate", "restore")
            and type(spec) is dict
            and spec.keys()
            == _PATHS
            | {
                "archive_sha256",
                "archive_size",
                "observer_sha256",
                "destination",
                "table",
                "backup_id",
                "connection",
                "shards",
            }
            and all(
                type(spec[k]) is str
                and Path(spec[k]).is_absolute()
                and ".." not in Path(spec[k]).parts
                and "\0" not in spec[k]
                for k in _PATHS
            )
            and spec["archive"].endswith(".afe")
            and valid_nonempty_pin(spec["archive_sha256"])
            and valid_archive_size(spec["archive_size"])
            and valid_nonempty_pin(spec["observer_sha256"])
            and all(
                type(spec[k]) is str
                and spec[k].strip()
                and "\0" not in spec[k]
                and len(spec[k].encode()) <= 1024
                for k in ("table", "connection")
            )
            and voter._id(spec["shards"]),
            "invalid replicated restore plan",
        )
        check_backup_id(spec["backup_id"])
        self.dest = spec["destination"]
        self._validate_destination()
        self.repository = Path(spec["repository"])
        require(
            all(
                not Path(spec[k]).is_relative_to(self.repository)
                for k in _PATHS - {"repository"}
            ),
            "restore repository must be isolated",
        )
        self.authority_fingerprints = (spec["observer_sha256"],)

    def _sample(self, ctx, data, *, deadline=None):
        row = self.observer.sample(
            self,
            ctx,
            observe=self.observe,
            approved=self.approved,
            deadline=deadline,
            restore_position=(data.get("job_id"), data.get("cursor")),
        )
        require(
            isinstance(row, dict) and row["destination_sha256"] == digest(self.dest),
            "wrong replica destination",
        )
        if ctx.phase not in ("publish", "retire"):
            require(
                row.get("job") is None and row.get("ready") is None,
                "premature native job or placement",
            )
        self._check_authority(ctx, data, row)
        ctx.check()
        return row

    def check_limits(self, *, max_bytes, max_rows, **_):
        require(
            self.spec["archive_size"] <= max_bytes and self.spec["shards"] <= max_rows,
            "replica operation exceeds limits",
        )

    @contextmanager
    def admit(self, ctx, data):
        require(plan_digest(self, ctx) == self.approved, "replica plan changed")
        self.check_limits(max_bytes=ctx.max_bytes, max_rows=ctx.max_rows)
        spec = self.spec
        pins = []
        self.seen = None
        if ctx.phase != "cancel":
            if ctx.phase != "retire":
                require(
                    self.repository.resolve(strict=True) == self.repository,
                    "expected a canonical private repository",
                )
                directory = scratch_identity(self.repository, private=True)
                pins.append(directory)
                require(
                    data.get("repository", [directory[1].device, directory[1].inode])
                    == [directory[1].device, directory[1].inode],
                    "repository changed",
                )
                if not data.get("job_id"):
                    for name in ("archive", "archive_keyring", "antfly"):
                        inputs = (pin_executable if name == "antfly" else pin_file)(
                            spec[name]
                        )
                        if name == "archive":
                            require(
                                inputs[0][1][2] == spec["archive_size"],
                                "archive size changed",
                            )
                        if name == "archive_keyring":
                            require(
                                0 < inputs[0][1][2] <= ctx.memory_bytes // 16,
                                "oversized archive keyring",
                            )
                        require(
                            all(
                                not path.is_relative_to(self.repository)
                                for path, _ in inputs
                            ),
                            "restore input in staged repository",
                        )
                        pins.extend(inputs)
                    self.binding = digest(
                        [
                            _submitter(),
                            [[str(path), list(stamp)] for path, stamp in pins[1:]],
                        ]
                    )
                    require(
                        self.binding == data.get("binding", self.binding),
                        "replica source changed",
                    )
            if ctx.phase != "publish":
                self.seen = self._sample(ctx, data)
        self.guard = _Fence(pins)
        # Use the admission context here. The guarded context would recurse
        # into the tree walk while checking its pinned generations.
        self.guard.check_file = lambda *_: ctx.check()
        try:
            yield self.guard
        finally:
            self.seen = None
            self.guard = None

    def _cli(
        self, ctx, *args, read_only, before_spawn=None, cooperative_deadline=False
    ):
        ctx.check()
        try:
            value = native_report(
                [
                    self.spec["antfly"],
                    "--no-agent",
                    "--output",
                    "json",
                    *map(str, args),
                ],
                remaining_seconds(ctx.deadline),
                scratch=self.repository,
                memory_bytes=ctx.memory_bytes,
                deadline=ctx.deadline,
                read_check=ctx.check if read_only else None,
                before_spawn=before_spawn,
                cooperative_deadline=cooperative_deadline,
            )
        except subprocess.TimeoutExpired:
            raise TimeoutError("replica command expired") from None
        except subprocess.CalledProcessError:
            raise ValueError("replica command rejected") from None
        ctx.check()
        return value

    def validate(self, ctx, data):
        spec = self.spec
        require(
            not data and not _has_staging(self.repository),
            "expected an empty restore repository",
        )
        report = self._cli(
            ctx,
            "backup",
            "verify",
            "--input",
            spec["archive"],
            "--keyring",
            spec["archive_keyring"],
            "--max-input-bytes",
            spec["archive_size"],
            "--max-expanded-bytes",
            ctx.max_bytes,
            read_only=True,
        )
        EnvelopeDependency.read(report, "afe", required=True)
        require(
            report["format"] == "afe"
            and report["payload_format"] == "other"
            and report["size_bytes"] == spec["archive_size"]
            and report["sha256"] == spec["archive_sha256"]
            and valid_archive_size(report["payload_bytes"])
            and report["payload_bytes"] <= ctx.max_bytes
            and archive_ciphers(report) is not None,
            "encrypted archive verification failed",
        )
        st = self.guard.pins[0][1]
        return Step(
            dict(
                binding=self.binding,
                archive_proof=digest(report),
                payload_bytes=report["payload_bytes"],
                protection=digest([report["key_dependency"], archive_ciphers(report)]),
                repository=[st.device, st.inode],
                catalog=self.seen["catalog"],
            )
        )

    def prepare(self, ctx, data):
        s = self.spec
        report = self._cli(
            ctx,
            "backup",
            "inspect",
            "--input",
            s["archive"],
            "--keyring",
            s["archive_keyring"],
            "--max-input-bytes",
            s["archive_size"],
            "--max-expanded-bytes",
            ctx.max_bytes,
            read_only=True,
        )
        source = report["source"]
        # Inspection describes the authenticated plaintext payload. Its
        # archive_protection describes the encrypted file verified above.
        outer = source["archive_protection"]
        EnvelopeDependency.read(outer, "afe", required=True)
        require(
            source["format"] == "portable"
            and source["size_bytes"] == data["payload_bytes"]
            and valid_nonempty_pin(source["sha256"])
            and outer["ciphertext_size_bytes"] == s["archive_size"]
            and outer["ciphertext_sha256"] == s["archive_sha256"]
            and digest([outer["key_dependency"], archive_ciphers(outer)])
            == data["protection"]
            and report["completeness"]["scan_complete"] is True
            and report["completeness"].get("failure_code") is None
            and report["compatibility"].get("restore_blocker") is None
            and report["compatibility"].get("verdict") != "blocked"
            and type(report["inventory"]["shards"]) is int
            and report["inventory"]["shards"] == s["shards"],
            "expected verified portable archive",
        )
        return Step(
            dict(
                data,
                payload_sha256=source["sha256"],
                inventory_sha256=digest(report["inventory"]),
                catalog=self.seen["catalog"],
            )
        )

    def _tree(self, ctx):
        return root_generation(
            self.repository,
            ctx.max_bytes,
            ctx.max_rows + 2,
            independent=True,
            single_filesystem=True,
            check_member=self.guard.check_file,
        )

    def _manifest_paths(self):
        manifest = self.repository / (self.spec["backup_id"] + "-metadata.json")
        return manifest, manifest.with_name(manifest.name + ".publish.lock")

    @staticmethod
    def _publication_lock(lock):
        # The publisher keeps this private zero-byte sidecar so retries
        # and competing writers always lock the same inode.
        pins = pin_file(lock)
        info = lock.lstat()
        require(
            len(pins) == 1
            and pins[0][1][2] == 0
            and info.st_mode & 0o077 == 0
            and info.st_uid == os.geteuid()
            and info.st_nlink == 1
            and current_generations(pins),
            "invalid manifest publication lock",
        )
        return info.st_dev, info.st_ino

    def _staged(self, ctx, manifest_sha256, *, verify_shards, previous_lock=None):
        s = self.spec
        before = self._tree(ctx)
        path, lock = self._manifest_paths()
        current = self._publication_lock(lock)
        require(
            previous_lock is None or previous_lock == current, "replaced staging lock"
        )
        encoded = read_bytes(pin_file(path), limit=ctx.memory_bytes // 8)
        require(
            hashlib.sha256(encoded).hexdigest() == manifest_sha256,
            "staged manifest changed",
        )
        manifest = json.loads(encoded, object_pairs_hook=unique_fields)
        require(
            manifest["backup_id"] == s["backup_id"]
            and manifest["table_name"] == s["table"]
            and manifest["format"] == "portable"
            and type(manifest["shards"]) is list
            and len(manifest["shards"]) == s["shards"]
            and before.files == s["shards"] + 2,
            "unexpected staged restore contents",
        )
        found = {path, lock}
        for row in manifest["shards"]:
            ctx.check()
            relative = Path(row["snapshot_path"])
            file = self.repository / relative
            require(
                not relative.is_absolute()
                and str(relative) == row["snapshot_path"]
                and file not in found
                and file.is_relative_to(self.repository)
                and ".." not in file.parts
                and file.suffix == ".afb"
                and file.resolve(strict=True) == file,
                "invalid staged shard",
            )
            found.add(file)
            pins = pin_file(file)
            require(
                pins[0][1][2] == row["artifact_size_bytes"]
                and valid_nonempty_pin(row["artifact_sha256"])
                and (
                    not verify_shards
                    or digest_pinned(pins, deadline=ctx.deadline)
                    == row["artifact_sha256"]
                ),
                "staged shard changed",
            )
        require(before == self._tree(ctx), "replica staging changed")
        self.guard.pins.append((self.repository, before))
        return before

    def execute(self, ctx, data):
        s = self.spec
        previous_lock = None
        if ctx.retry:
            # A crash can leave a committed manifest or only partial files.
            # Reject aliases before asking the native publisher to reconcile
            # against the pinned source, and do not allow it to republish an
            # already visible manifest or switch to another lock inode.
            manifest, lock = self._manifest_paths()
            require(
                self._tree(ctx).files <= s["shards"] + 2, "unexpected stage contents"
            )
            if os.path.lexists(lock) or os.path.lexists(manifest):
                previous_lock = self._publication_lock(lock)
            if os.path.lexists(manifest):
                self.guard.pins.extend(pin_file(manifest))
        else:
            require(not _has_staging(self.repository), "staging occupied")
        receipt = self._cli(
            ctx,
            "restore",
            "--stage-only",
            "--input",
            s["archive"],
            "--keyring",
            s["archive_keyring"],
            "--source-sha256",
            s["archive_sha256"],
            "--backup-id",
            s["backup_id"],
            "--table",
            s["table"],
            "--connection",
            s["connection"],
            "--location",
            self.repository.as_uri(),
            read_only=False,
            # Only local --input supports this timer. Submission by
            # manifest has its own freshness and idempotency checks.
            before_spawn=ctx.check,
            cooperative_deadline=True,
        )
        pin = receipt["table_manifest_sha256"]
        require(
            receipt["backup_id"] == s["backup_id"]
            and receipt["table_name"] == s["table"]
            and valid_nonempty_pin(pin),
            "invalid replica staging receipt",
        )
        tree = self._staged(ctx, pin, verify_shards=False, previous_lock=previous_lock)
        return Step(
            dict(
                data,
                table_manifest_sha256=pin,
                tree=tree.digest.hex(),
                bytes=tree.size,
                files=tree.files,
                catalog=self.seen["catalog"],
            )
        )

    def verify(self, ctx, data):
        tree = self._staged(ctx, data["table_manifest_sha256"], verify_shards=True)
        require(tree.digest.hex() == data["tree"], "changed staged snapshot")
        return Step(
            dict(
                data,
                catalog=self.seen["catalog"],
                verified_ms=time.time_ns() // 1000000,
            ),
            evidence=self._verified(data),
        )

    def _verified(self, data):
        return dict(
            archive_sha256=self.spec["archive_sha256"],
            archive_proof=data["archive_proof"],
            payload_sha256=data["payload_sha256"],
            inventory_sha256=data["inventory_sha256"],
            destination_sha256=digest(self.dest),
            table_manifest_sha256=data["table_manifest_sha256"],
            tree_sha256=data["tree"],
        )

    def _job(self, job, data):
        require(
            _valid_job_id(job["job_id"])
            and job["job_id"] == data.get("job_id", job["job_id"])
            and job["key_sha256"] == digest(self.key)
            and job["table_sha256"] == digest(self.spec["table"])
            and job["backup_sha256"] == digest(self.spec["backup_id"])
            and job["table_manifest_sha256"] == data["table_manifest_sha256"]
            and job["scope"] == "table"
            and type(job["total_table_count"]) is int
            and job["total_table_count"] == 1
            and voter._id(job["created_at_ms"])
            and job["created_at_ms"] == data.get("created_at_ms", job["created_at_ms"])
            and job["cancel_requested"] is False
            and job["phase"] in ("queued", "running", "succeeded")
            and type(job["attempt_id"]) is int
            and data.get("attempt_id", 0) <= job["attempt_id"] < 2**64
            and all(type(job[k]) is int and job[k] in (0, 1) for k in _COUNTS)
            and job["published_table_count"]
            >= max(data.get("visible", 0), job["completed_table_count"])
            and job["completed_table_count"] >= data.get("completed", 0),
            "wrong, stale or failed native job",
        )
        if job["phase"] == "succeeded":
            require(
                job["attempt_id"] > 0 and [job[k] for k in _COUNTS] == [1, 1, 0],
                "native job not durable",
            )

    def publish(self, ctx, data):
        require(ctx.evidence["verify"] == self._verified(data), "source proof changed")
        tree = self._tree(ctx)
        require(tree.digest.hex() == data["tree"], "staging changed before publication")
        self.guard.pins.append((self.repository, tree))
        identified = "job_id" in data
        if ctx.dispatched():
            # A job created after a paginated scan is newer than its last
            # cursor. Restart at the head after a possible lost submission.
            # A failed read alone still retries its exact bounded page.
            data.pop("cursor", None)
            # Committing an intermediate page consumes the turn's dispatch
            # intent. Carry its authority in authenticated progress until we
            # find the original job or reach the end of that same scan.
            data["reconciling_dispatch"] = True
        cutoff = min(int(ctx.deadline * 1e9), time.monotonic_ns() + SAMPLE_NS)
        row = self._sample(ctx, data, deadline=cutoff)
        job = row["job"]
        require(
            job is None or identified or data.get("reconciling_dispatch") is True,
            "native job predates restore dispatch",
        )
        data.update(catalog=row["catalog"], polls=data.get("polls", 0) + 1)
        if job is None:
            require("job_id" not in data, "admitted job unavailable")
            if row["cursor"] is not None:
                cursor = row["cursor"]
                require(
                    re.fullmatch("[1-9][0-9]{0,19}", cursor)
                    and int(cursor) < int(data.get("cursor", 2**64)),
                    "invalid job cursor",
                )
                return Step(dict(data, cursor=cursor), done=False)
            owner = row["owner"]
            require(
                voter._id(owner) and self._can_submit(row),
                "unsafe native admission retry",
            )

            def before_submit():
                # Keep the exact observation and the native idempotency
                # window live through scratch setup and the dispatch sync.
                # Neither shortens the worker's deadline once it starts.
                self.guard.submission = data["verified_ms"], cutoff
                try:
                    ctx.before_dispatch()
                finally:
                    self.guard.submission = None

            # The server compares the explicit digest at admission and during
            # recovery. Replaying this exact key can only resume that request.
            reply = self._cli(
                ctx,
                "restore",
                "--backup-id",
                self.spec["backup_id"],
                "--table-manifest-sha256",
                data["table_manifest_sha256"],
                "--table",
                self.spec["table"],
                "--connection",
                self.spec["connection"],
                "--location",
                self.repository.as_uri(),
                "--idempotency-key",
                self.key,
                "--url",
                self.dest["owners"][owner - 1],
                read_only=False,
                before_spawn=before_submit,
            )
            job = _public_job(reply)
            row["ready"] = None
        self._job(job, data)
        data.pop("cursor", None)
        data.pop("reconciling_dispatch", None)
        data.update(
            job_id=job["job_id"],
            created_at_ms=job["created_at_ms"],
            attempt_id=job["attempt_id"],
            visible=job["published_table_count"],
            completed=job["completed_table_count"],
        )
        # Even an immediately terminal submit needs an independent GET and
        # the exact serving placements. A visible table isn't a recovered one.
        if not identified or job["phase"] != "succeeded" or row["ready"] is None:
            return Step(data, done=False)
        ready = row["ready"]
        placement = self._ready(ready)
        return Step(
            dict(data, processes=ready["processes"]),
            evidence=dict(
                job_id=job["job_id"],
                attempt_id=job["attempt_id"],
                job_sha256=digest(job),
                table_manifest_sha256=data["table_manifest_sha256"],
                placement_sha256=placement,
                reports_sha256=ready["reports_sha256"],
                envelopes_sha256=ready["envelopes_sha256"],
                requires_cold_rejoin=True,
                **self._placement_details(ready),
            ),
        )

    def cancel(self, ctx, data):
        require("job_id" not in data, "native publication started")
        ctx.check()
        root, identity = scratch_identity(self.repository, private=True)
        require(
            self.repository.resolve(strict=True) == self.repository
            and data.get("repository", [identity.device, identity.inode])
            == [identity.device, identity.inode],
            "changed repository on cancellation",
        )
        self.guard.pins.append((root, identity))
        retained = _has_staging(root)
        self.guard.cancel_stage = root, retained
        return Step(
            data,
            evidence=dict(
                unpublished=True,
                private_staging_retained=retained,
                source_retired=False,
            ),
        )


class ReplicaRestoreAdapter(StagedTableRestoreAdapter):
    backends = ("raft", "quepaxa")
    observer = _OBSERVER

    def _validate_destination(self):
        dest = self.dest
        require(
            dest.keys()
            == {
                "backend",
                "cluster",
                "generation",
                "catalog",
                "voters",
                "owners",
                "roots_sha256",
                "primary_sha256",
            }
            and dest["backend"] == self.backend
            and valid_nonempty_pin(dest["roots_sha256"])
            and valid_nonempty_pin(dest["primary_sha256"])
            and type(dest["owners"]) is list
            and len({_url(url) for url in dest["owners"]}) == len(dest["owners"])
            and dest["catalog"] == list(range(1, len(dest["owners"]) + 1))
            and type(dest["voters"]) is list
            and len(set(dest["voters"])) == len(dest["voters"]) >= 3
            and all(
                re.fullmatch("[1-9][0-9]{0,19}", node) and voter._id(int(node))
                for node in dest["voters"]
            ),
            "invalid replica enrollment",
        )
        roster.catalog_observers(dest["catalog"], dest["cluster"], dest["generation"])

    def describe(self):
        return dict(
            scope="replicated-table:" + digest([self.dest, self.spec["table"]]),
            dependencies=[
                "archive:" + self.spec["archive_sha256"],
                "replica-roster:" + digest(self.dest),
            ],
            estimated={
                "bytes": self.spec["archive_size"],
                "shards": self.spec["shards"],
            },
            prerequisites=[
                "isolated protected repository",
                "authenticated voter observations",
                "all-voter recovery after native publication",
            ],
        )

    def _check_authority(self, ctx, data, row):
        cut = row["catalog"]
        prior = data.get("catalog", {})
        require(
            voter._id(cut["index"]) and cut["index"] >= prior.get("index", 0),
            "catalog rollback",
        )
        if self.backend == "raft":
            require(
                voter._id(cut["term"])
                and voter._id(cut["leader"])
                and cut["leader"] in self.dest["catalog"]
                and cut["term"] >= prior.get("term", 0)
                and (
                    cut["term"] != prior.get("term") or cut["leader"] == prior["leader"]
                ),
                "stale Raft leadership",
            )
        else:
            require(
                valid_nonempty_pin(cut["prefix"])
                and (
                    cut["index"] != prior.get("index")
                    or cut["prefix"] == prior["prefix"]
                ),
                "changed QuePaxa prefix",
            )

    def _can_submit(self, row):
        return row["owner"] in self.dest["catalog"]

    def _ready(self, ready):
        require(
            isinstance(ready, dict)
            and voter._id(ready["table_id"])
            and sorted(set(ready["groups"])) == ready["groups"]
            and len(ready["groups"]) == self.spec["shards"]
            and all(map(voter._id, ready["groups"]))
            and valid_nonempty_pin(ready["placement_sha256"])
            and valid_nonempty_pin(ready["envelopes_sha256"])
            and valid_nonempty_pin(ready["reports_sha256"]),
            "missing durable voter placement",
        )
        processes = ready["processes"]
        require(
            processes.keys() == {"catalog", "data"}
            and processes["catalog"].keys() == set(map(str, self.dest["catalog"]))
            and processes["data"].keys() == set(self.dest["voters"]),
            "changed replica roster",
        )
        pids = [p for group in processes.values() for p in group.values()]
        require(
            len(set(pids)) == len(pids) and all(map(voter._id, pids)),
            "invalid replica process evidence",
        )
        return digest(
            [
                self.dest,
                ready["table_id"],
                ready["groups"],
                ready["placement_sha256"],
                ready["envelopes_sha256"],
            ]
        )

    def retire(self, ctx, data):
        job = self.seen["job"]
        self._job(job, data)
        ready = self.seen["ready"]
        proof = ctx.evidence["publish"]
        require(
            digest(job) == proof["job_sha256"]
            and self._ready(ready) == proof["placement_sha256"],
            "different job or placement after recovery",
        )
        require(
            all(
                ready["processes"][kind][k] != pid
                for kind, group in data["processes"].items()
                for k, pid in group.items()
            ),
            "cold replica restart required",
        )
        return Step(
            dict(data, catalog=self.seen["catalog"]),
            evidence=dict(
                cold_recovery=True,
                job_id=data["job_id"],
                placement_sha256=proof["placement_sha256"],
                reports_sha256=ready["reports_sha256"],
                envelopes_sha256=ready["envelopes_sha256"],
                source_retired=False,
            ),
        )


def _valid_job_id(value):
    return type(value) is str and _JOB.fullmatch(value) and int(value) < 2**63
