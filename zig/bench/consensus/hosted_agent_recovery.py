# SPDX-License-Identifier: Apache-2.0
"""Qualify co-located agent voters using three production metadata processes."""

import argparse
import json
import os
import re
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from contextlib import ExitStack
from pathlib import Path


def server_command(binary, role):
    return [binary, role] if Path(binary).name == "antfly" else [binary]


class MetadataCluster:
    default_incarnation = "2" * 32

    def __init__(
        self, binary, root, *, voters=3, log_dir=None, quorum_ranked_sql=False
    ):
        self.binary = binary
        self.root = root
        self.voters = voters
        self.log_dir = log_dir
        self.quorum_ranked_sql = quorum_ranked_sql
        self.processes = {}
        self.logs = {}
        self.cluster = {}
        self.sockets = []
        self.credentials = {
            "ANTFLY_QUEPAXA_PEER_KEY": secrets.token_hex(32),
            "ANTFLY_INTERNAL_SERVICE_SECRET": secrets.token_hex(32),
            "ANTFLY_INTERNAL_SERVICE_ISSUER": "quepaxa-qualification",
        }

    def __enter__(self):
        try:
            for _ in range(2 * self.voters):
                sock = socket.socket()
                self.sockets.append(sock)
                sock.bind(("127.0.0.1", 0))
            for idx in range(self.voters):
                peer, admin = self.sockets[2 * idx : 2 * idx + 2]
                self.cluster[str(idx + 1)] = {
                    "raft_url": f"http://127.0.0.1:{peer.getsockname()[1]}",
                    "orchestration_url": f"http://127.0.0.1:{admin.getsockname()[1]}",
                }
        except BaseException:
            self.close()
            raise
        return self

    def close(self):
        # A failed stop must not strand the remaining voters when the
        # outer recovery fixture is about to unmount their storage.
        with ExitStack() as cleanup:
            for node in reversed(self.processes):
                cleanup.callback(self.stop, node)
            for sock in reversed(self.sockets):
                cleanup.callback(sock.close)

    def __exit__(self, *_):
        self.close()

    def start(
        self,
        node,
        mode=None,
        claim=None,
        *,
        incarnation=default_incarnation,
        binary=None,
        catalog=False,
        catalog_compact_after_entries=None,
        initial_placement=False,
        placement_backend="raft",
        five_voter_shards=False,
        reconcile_successors=False,
        repair_placements=False,
        repair_failed_stores=False,
        automatic_split_bytes=None,
        write_agent_backup=None,
        recover_agent_backup=None,
        fresh_agent_root=None,
    ):
        home = (
            self.root / str(node)
            if fresh_agent_root is None
            else fresh_agent_root / "runtime"
        )
        home.mkdir(exist_ok=True)
        command = [
            *server_command(binary or self.binary, "metadata"),
            "--id",
            str(node),
            "--data-dir",
            str(home),
            "--cluster",
            json.dumps(self.cluster),
            "--raft-host",
            "127.0.0.1",
            "--raft-port",
            self.cluster[str(node)]["raft_url"].rsplit(":", 1)[1],
            "--api-host",
            "127.0.0.1",
            "--api-port",
            self.cluster[str(node)]["orchestration_url"].rsplit(":", 1)[1],
            "--health",
            "false",
            "--auth",
            "false",
        ]
        if automatic_split_bytes is not None:
            config = home / "split-config.json"
            config.write_text(
                json.dumps(
                    {
                        "disable_shard_alloc": False,
                        "max_shard_size_bytes": automatic_split_bytes,
                        "max_shards_per_table": 2,
                    }
                )
            )
            command.extend(("--config", str(config)))
        if mode is not None:
            group = (1 << 63) | 1 if catalog else 901
            profile = {"group": group, "incarnation": incarnation, "mode": mode}
            if self.quorum_ranked_sql:
                assert catalog
                profile["quorum_ranked_sql"] = True
            if catalog_compact_after_entries is not None:
                assert catalog
                profile["compact_after_entries"] = catalog_compact_after_entries
            if initial_placement:
                profile["initial_placement"] = True
                profile["initial_placement_backend"] = placement_backend
            if five_voter_shards:
                profile["five_voter_shards"] = True
            if reconcile_successors:
                profile["reconcile_successors"] = True
            if repair_placements:
                profile["repair_placements"] = True
            if repair_failed_stores:
                profile["repair_failed_stores"] = True
            if claim is not None:
                profile["claim_from_generation"] = claim
            if recover_agent_backup is not None:
                profile["recover_paired_projections_from_backup"] = str(
                    recover_agent_backup
                )
            path = home / "profile.json"
            path.write_text(json.dumps(profile))
            flag = "--quepaxa-catalog" if catalog else "--quepaxa-agents"
            command.extend([flag, str(path)])
        if write_agent_backup is not None:
            command.extend(["--write-agent-backup", str(write_agent_backup)])
        if fresh_agent_root is not None:
            command.extend(
                (
                    "--replica-root-dir",
                    str(fresh_agent_root / "catalog"),
                    "--replica-catalog-path",
                    str(fresh_agent_root / "catalog.txt"),
                    "--snapshot-root-dir",
                    str(fresh_agent_root / "snapshots"),
                )
            )
        self.start_process(node, command, home, {**os.environ, **self.credentials})

    def start_process(self, node, command, home, env):
        """Start a local voter and keep its lifetime under the cluster guard."""
        if node in self.processes or str(node) not in self.cluster:
            raise ValueError("unexpected local voter start")
        for sock in self.sockets[2 * node - 2 : 2 * node]:
            sock.close()
        self.logs[node] = (
            self.log_dir / f"metadata-{node}-process.log"
            if self.log_dir is not None
            else home / "process.log"
        )
        with self.logs[node].open("ab" if self.log_dir is not None else "wb") as log:
            self.processes[node] = subprocess.Popen(
                command,
                stdout=log,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                env=env,
            )

    def stop(self, node):
        proc = self.processes[node]
        proc.kill()
        proc.wait(timeout=15)
        del self.processes[node]

    def wait_for(self, node, text):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            log = self.logs[node].read_text(errors="replace")
            if text in log:
                return
            if self.processes[node].poll() is not None:
                break
            time.sleep(0.1)
        raise AssertionError(f"node {node} did not report {text!r}\n{log[-6000:]}")

    def create_job(self, node, query="durable publication"):
        jobs_url = (
            self.cluster[str(node)]["orchestration_url"] + "/db/v1/agents/research/jobs"
        )
        payload = {
            "request": {
                "query": query,
                "queries": [{"table": "docs"}],
                "generator": {
                    "provider": "ollama",
                    "model": "qualification",
                    "url": "http://127.0.0.1:1",
                },
            },
            "advance": 0,
        }
        request = urllib.request.Request(
            jobs_url,
            data=json.dumps(payload).encode(),
            headers={"Content-Type": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=15) as response:
            if response.status != 202:
                raise AssertionError(f"job submission returned HTTP {response.status}")
            accepted = json.load(response)
            location = response.headers["Location"]
        if location != "/db/v1/agents/research/jobs/" + accepted["job_id"]:
            raise AssertionError("job receipt and Location disagree")
        return accepted, location

    def cancel_job(self, node, path):
        url = self.cluster[str(node)]["orchestration_url"] + path + "/cancel"
        with urllib.request.urlopen(
            urllib.request.Request(url, data=b""), timeout=15
        ) as response:
            if response.status != 200:
                raise AssertionError(f"cancel returned HTTP {response.status}")
            return json.load(response)

    def mcp_task(self, node, method, params):
        version = "2026-07-28"
        headers = {
            "Content-Type": "application/json",
            "Mcp-Protocol-Version": version,
            "Mcp-Method": method,
        }
        if method == "tools/call":
            headers["Mcp-Name"] = params["name"]
        params = {
            **params,
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": version,
                "io.modelcontextprotocol/clientCapabilities": {
                    "extensions": {"io.modelcontextprotocol/tasks": {}}
                },
            },
        }
        body = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        url = self.cluster[str(node)]["orchestration_url"] + "/mcp/v1"
        request = urllib.request.Request(
            url, data=json.dumps(body).encode(), headers=headers
        )
        try:
            with urllib.request.urlopen(request, timeout=15) as response:
                reply = json.load(response)
        except urllib.error.HTTPError as err:
            with err:
                raise AssertionError(
                    f"{method} on node {node} returned HTTP {err.code} {err.read(4096)!r}"
                ) from err
        if "error" in reply or reply.get("id") != body["id"]:
            raise AssertionError(f"unexpected MCP reply {reply!r}")
        return reply["result"]

    def check_worker_unavailable(self, node, path):
        for operation, args in (
            (self.create_job, (node,)),
            (self.cancel_job, (node, path)),
        ):
            try:
                operation(*args)
            except urllib.error.HTTPError as err:
                with err:
                    if err.code != 503:
                        raise
            else:
                raise AssertionError(f"node {node} acknowledged {operation.__name__}")

    def check_read(self, node, path, expected, accepted=None):
        url = self.cluster[str(node)]["orchestration_url"] + path
        try:
            with urllib.request.urlopen(url, timeout=15) as response:
                status = response.status
                row = json.load(response)
                if accepted is not None:
                    for field in ("job_id", "created_at_ms", "query"):
                        if row[field] != accepted[field]:
                            raise AssertionError(
                                f"node {node}: acknowledged {field} changed"
                            )
        except urllib.error.HTTPError as err:
            status = err.code
            err.close()
            row = None
        if status != expected:
            raise AssertionError(f"node {node}: expected HTTP {expected}, got {status}")
        return row

    def wait_for_catalog_commit(self, node, index):
        url = self.cluster[str(node)]["orchestration_url"] + "/metadata/v1/status"
        deadline = time.monotonic() + 15
        while time.monotonic() < deadline:
            with urllib.request.urlopen(url, timeout=5) as response:
                status = json.load(response)
            if status["metadata_raft_commit_index"] >= index:
                return
            time.sleep(0.05)
        raise AssertionError(f"voter {node} did not learn catalog commit {index}")


def exercise(binary, root):
    job_path = "/db/v1/agents/research/jobs/rsj_0123456789abcdef0123456789abcdef"
    with MetadataCluster(binary, root) as host:
        for node in (1, 2, 3):
            host.start(node, "provision", 0 if node == 2 else None)
            if node == 1:
                host.wait_for(node, "metadata admin api listening")
                host.check_read(node, job_path, 503)
                # No placement has committed. Refuse worker-only requests
                # even though the local HTTP listener is already serving.
                host.check_worker_unavailable(node, job_path)
        for node in host.processes:
            host.wait_for(node, "agent placement verified")
            host.check_read(node, job_path, 404)
        host.wait_for(2, "agent worker assigned group=901 node=2 generation=2")
        # Submit through a follower. The receipt and Location must survive
        # forwarding to the assigned worker.
        accepted, job_path = host.create_job(1)
        for node in host.processes:
            host.check_read(node, job_path, 200, accepted)
        host.stop(1)
        host.stop(3)
        host.check_read(2, job_path, 503)
        host.check_worker_unavailable(2, job_path)
        host.stop(2)
        # A crossed profile must be rejected even if the old quorum is down.
        host.start(1, "recover", incarnation="3" * 32)
        host.wait_for(1, "ReplicaManifestMismatch")
        if host.processes[1].wait(timeout=15) == 0:
            raise AssertionError("foreign voter manifest was accepted")
        del host.processes[1]
        # Boot the old follower majority first. Its first worker is still the
        # offline node. Claim exactly that generation before bringing it back.
        host.start(1, "recover")
        host.start(3, "recover", 2)
        for node in (1, 3):
            host.wait_for(node, "agent placement verified")
            host.check_read(node, job_path, 200, accepted)
        host.wait_for(3, "agent worker assigned group=901 node=3 generation=")
        host.start(2, "recover", 0)
        host.wait_for(2, "retained the newer committed worker assignment")
        host.check_read(2, job_path, 200, accepted)
        for node in (1, 2, 3):
            if host.check_read(node, job_path, 200, accepted)["cancel_requested"]:
                raise AssertionError("the isolated worker cancelled the job")
        # The former worker has rejoined. An ordinary request sent there must
        # now reach the successor under the successor's committed assignment.
        cancellation = host.cancel_job(2, job_path)
        if cancellation["state"] != "cancelled" or not cancellation["cancel_requested"]:
            raise AssertionError("successor failed to cancel the queued job")
        for node in (1, 2, 3):
            if host.check_read(node, job_path, 200, accepted) != cancellation:
                raise AssertionError(f"node {node} lost the successor's cancellation")
        accepted, job_path = host.create_job(2)
        for node in (1, 2, 3):
            host.check_read(node, job_path, 200, accepted)
        cancelled_task = host.mcp_task(
            2,
            "tasks/cancel",
            {
                "taskId": f"research:{accepted['job_id']}",
            },
        )
        if cancelled_task["resultType"] != "complete":
            raise AssertionError(f"unexpected MCP cancellation {cancelled_task!r}")
        for node in (1, 2, 3):
            row = host.check_read(node, job_path, 200, accepted)
            if not row["cancel_requested"] or row["state"] != "cancelled":
                raise AssertionError(
                    f"node {node} missed the forwarded MCP cancellation"
                )

        created_task = host.mcp_task(
            1,
            "tools/call",
            {
                "name": "research",
                "arguments": {
                    "query": "forwarded MCP research",
                    "tableName": "docs",
                    "generator": {
                        "provider": "ollama",
                        "model": "qualification",
                        "url": "http://127.0.0.1:1",
                    },
                },
            },
        )
        if created_task["resultType"] != "task" or not created_task[
            "taskId"
        ].startswith("research:"):
            raise AssertionError(f"unexpected MCP task receipt {created_task!r}")
        job_id = created_task["taskId"].split(":", 1)[1]
        task_path = f"/db/v1/agents/research/jobs/{job_id}"
        accepted_task = host.check_read(3, task_path, 200)
        if accepted_task["query"] != "forwarded MCP research":
            raise AssertionError("the assigned worker lost the forwarded MCP request")
        for node in (1, 2):
            host.check_read(node, task_path, 200, accepted_task)
        retrieval_task = host.mcp_task(
            1,
            "tools/call",
            {
                "name": "retrieval",
                "arguments": {"query": "forwarded MCP retrieval", "tableName": "docs"},
            },
        )
        if retrieval_task["resultType"] != "task" or not retrieval_task[
            "taskId"
        ].startswith("retrieval:"):
            raise AssertionError(
                f"unexpected retrieval task receipt {retrieval_task!r}"
            )
        for node in (3, 1, 2):
            host.stop(node)
        for node in (1, 2):
            host.start(node, "recover")
        for node in (1, 2):
            host.wait_for(node, "agent placement verified")
            host.check_read(node, task_path, 200, accepted_task)
            host.mcp_task(node, "tasks/get", {"taskId": retrieval_task["taskId"]})


def _private_keyring(root, purpose):
    path = root / f"{purpose}-keys.json"
    with os.fdopen(
        os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w"
    ) as out:
        json.dump(
            {
                "active": purpose,
                "keys": [{"id": purpose, "key": secrets.token_hex(32)}],
            },
            out,
        )
    return str(path)


def _verify_staged_voter(root):
    from hosted_catalog_recovery import require_encrypted_contents

    envelopes = set()
    for role in ("catalog", "catalog.quepaxa-agents"):
        replica = root / role
        files = list(replica.rglob("directory.key"))
        for projection in (True, False):
            matches = [
                file
                for file in files
                if ("metadata-apply-store" in file.relative_to(replica).parts)
                == projection
            ]
            if not matches:
                kind = "projection" if projection else "journal"
                raise AssertionError(f"missing {role} {kind} enrollment")
            for file in matches:
                raw = file.read_bytes()
                if not raw or raw in envelopes:
                    raise AssertionError(f"missing or reused key envelope in {file}")
                envelopes.add(raw)
    require_encrypted_contents([root], "captured before cancellation")


def exercise_paired_backup(binary, root, *, fresh_openssl=None):
    backup = root / "agent-backup.bin"
    keyring = _private_keyring(root, "agent")
    with MetadataCluster(binary, root) as host:
        host.credentials["ANTFLY_AGENT_BACKUP_KEYRING"] = keyring
        for node in (1, 2, 3):
            host.start(node, "provision", 0 if node == 2 else None)
        for node in (1, 2, 3):
            host.wait_for(node, "agent placement verified")
        origin, job_path = host.create_job(2, "captured before cancellation")
        host.check_read(3, job_path, 200, origin)

        host.stop(3)
        host.start(3, "recover", write_agent_backup=backup)
        host.wait_for(3, f"paired agent backup written path={backup}")
        with backup.open("rb") as artifact:
            if artifact.read(8) != b"ANTFLYE\n":
                raise AssertionError("expected an encrypted paired backup")
        # The operator gets the cut from the successful export. The artifact
        # hides the source grant, including the catalog and agent identities.
        cut = re.search(
            r"paired agent backup cut index=(\d+) metadata_group=(\d+) "
            r"metadata_incarnation=([0-9a-f]{32}) agent_group=(\d+) "
            r"agent_incarnation=([0-9a-f]{32})",
            host.logs[3].read_text(errors="replace"),
        )
        if cut is None:
            raise AssertionError("paired backup did not report its catalog cut")
        catalog_cut = int(cut[1])
        grant = {
            "metadata_group": int(cut[2]),
            "metadata_incarnation": cut[3],
            "agent_group": int(cut[4]),
            "agent_incarnation": cut[5],
        }
        if backup.stat().st_mode & 0o077:
            raise AssertionError("paired backup is accessible to other users")

        terminal = host.cancel_job(1, job_path)
        if terminal["state"] != "cancelled":
            raise AssertionError("cancellation after backup did not commit")
        for node in (2, 3):
            if host.check_read(node, job_path, 200, origin) != terminal:
                raise AssertionError(f"node {node} missed cancellation before shutdown")
            host.wait_for_catalog_commit(node, catalog_cut)
        for node in (1, 2, 3):
            host.stop(node)
        for node in (2, 3):
            metadata = root / str(node) / "metadata"
            for projection in (
                metadata / "replicas" / "metadata-apply-store",
                metadata / "replicas.quepaxa-agents" / "metadata",
            ):
                projection.rename(projection.with_name(projection.name + ".parked"))
            host.start(node, "recover", recover_agent_backup=backup)
        for node in (2, 3):
            host.wait_for(node, "agent placement verified")
            if host.check_read(node, job_path, 200, origin) != terminal:
                raise AssertionError(
                    f"cold voter {node} lost the post-backup cancellation"
                )
        new, new_path = host.create_job(3, "committed by the recovered majority")
        for node in (2, 3):
            host.check_read(node, new_path, 200, new)

        if fresh_openssl is not None:
            for node in (2, 3):
                host.stop(node)
            admit_replacements(host, backup, grant, fresh_openssl)
            for node in (2, 3):
                host.wait_for(node, "agent placement verified")
                recovered = host.check_read(node, job_path, 200, origin)
                if recovered["state"] == "cancelled":
                    raise AssertionError(
                        "fresh recovery replayed a post-backup cancellation"
                    )
                host.check_read(node, new_path, 404)
            fresh, fresh_path = host.create_job(3, "committed by fresh voters")
            for node in (2, 3):
                host.check_read(node, fresh_path, 200, fresh)


def admit_replacements(host, backup, grant, openssl):
    # This fixture controls every original voter and stops them before signing.
    if host.processes:
        raise AssertionError("an original voter can still serve")
    # The replacement disks use independent wrapping keys. Keep the backup
    # keyring for authenticating the original cut throughout admission.
    for variable, purpose in (
        ("ANTFLY_RAFT_METADATA_KEYRING", "catalog"),
        ("ANTFLY_QUEPAXA_WAL_KEYRING", "agent-journal"),
        ("ANTFLY_QUEPAXA_METADATA_KEYRING", "agent-projection"),
    ):
        host.credentials[variable] = _private_keyring(host.root, purpose)
    signer = host.root / "fencer.pem"
    subprocess.run(
        [openssl, "genpkey", "-algorithm", "ML-DSA-87", "-out", signer], check=True
    )
    public = subprocess.check_output(
        [openssl, "pkey", "-in", signer, "-pubout", "-outform", "DER"]
    )
    spki = bytes.fromhex("30820a32300b060960864801650304031303820a2100")
    if len(public) != len(spki) + 2592 or not public.startswith(spki):
        raise AssertionError("expected an ML-DSA-87 public key")
    env = {
        **os.environ,
        **host.credentials,
        "ANTFLY_AGENT_RECOVERY_AUTHORITY_KEY": public[len(spki) :].hex(),
    }
    admitted_signature = None
    for node in (2, 3):
        fresh = host.root / f"replacement-{node}"
        plan = host.root / f"recovery-{node}.json"
        plan.write_text(
            json.dumps(
                {
                    "backup": str(backup),
                    "root": str(fresh),
                    "node": node,
                    "grant": grant,
                }
            )
        )
        challenge = bytes.fromhex(
            subprocess.check_output(
                [
                    *server_command(host.binary, "metadata"),
                    "--stage-agent-recovery",
                    plan,
                ],
                env=env,
                text=True,
                timeout=90,
            )
        )
        _verify_staged_voter(fresh)
        challenge_file = fresh / "catalog" / "antfly-agent-backup-stage.v1"
        if len(challenge) != 112 or challenge_file.read_bytes() != challenge:
            raise AssertionError("operator challenge differs from staged bytes")
        if admitted_signature is None:
            host.start(node, "recover", fresh_agent_root=fresh)
            status = host.processes[node].wait(timeout=15)
            log = host.logs[node].read_text(errors="replace")
            host.stop(node)
            blocked = (
                "AgentBackupAwaitingAdmission" in log
                or "MissingReplicaEnrollment" in log
            )
            if status == 0 or not blocked:
                raise AssertionError(
                    f"the staged voter started without a receipt: {log}"
                )
        signature = subprocess.check_output(
            [
                openssl,
                "pkeyutl",
                "-sign",
                "-rawin",
                "-pkeyopt",
                "context-string:antfly/agent-backup-admission/mldsa87/v1",
                "-inkey",
                signer,
                "-in",
                challenge_file,
            ]
        )
        receipt = host.root / f"recovery-{node}.sig"
        command = [
            *server_command(host.binary, "metadata"),
            "--admit-agent-recovery",
            plan,
            "--agent-recovery-signature",
            receipt,
        ]
        if admitted_signature is not None:
            receipt.write_text(admitted_signature.hex() + "\n")
            rejected = subprocess.run(command, env=env, capture_output=True, timeout=90)
            if (
                rejected.returncode == 0
                or b"InvalidAgentBackupAdmission" not in rejected.stderr
            ):
                raise AssertionError(
                    f"a receipt for another voter was not rejected: {rejected.stderr!r}"
                )
        receipt.write_text(signature.hex() + "\n")
        subprocess.run(command, env=env, check=True, timeout=90)
        admitted_signature = signature
    for node in (2, 3):
        host.start(node, "recover", fresh_agent_root=host.root / f"replacement-{node}")


def exercise_rolling(candidate, previous, root):
    with MetadataCluster(candidate, root) as host:
        for node in (1, 2, 3):
            host.start(node, "provision", 0 if node == 2 else None, binary=previous)
        for node in (1, 2, 3):
            host.wait_for(node, "agent placement verified")
        host.wait_for(2, "agent worker assigned group=901 node=2 generation=2")
        receipts = [host.create_job(2, "before upgrade")]

        def check_receipts(node):
            for receipt, path in receipts:
                observed = host.check_read(node, path, 200, receipt)
                if receipt["state"] == "cancelled" and observed != receipt:
                    raise AssertionError(f"node {node} lost the terminal row at {path}")

        for node in (1, 2, 3):
            host.stop(node)
            host.start(node, "recover")
            host.wait_for(node, "agent placement verified")
            check_receipts(node)
            if node == 1:
                # The previous writer needs a candidate voter to commit.
                host.stop(3)
                receipts.append(
                    host.create_job(2, "previous writer with candidate follower")
                )
                host.start(3, "recover", binary=previous)
                host.wait_for(3, "agent placement verified")
            if node == 2:
                # The candidate writer needs a previous voter to commit.
                host.stop(1)
                receipts.append(
                    host.create_job(2, "candidate writer with previous follower")
                )
                host.start(1, "recover")
                host.wait_for(1, "agent placement verified")
            receipts.append(host.create_job(2, f"upgraded node {node}"))

        _, path = receipts[-1]
        cancellation = host.cancel_job(2, path)
        if cancellation["state"] != "cancelled" or not cancellation["cancel_requested"]:
            raise AssertionError("candidate failed to cancel the last acknowledged job")
        receipts[-1] = cancellation, path

        # Only the old executable and the two non-writers' candidate-written
        # directories are available to recover the last acknowledged job.
        for node in (2, 1, 3):
            host.stop(node)
        host.start(1, "recover", 2, binary=previous)
        host.start(3, "recover", binary=previous)
        host.wait_for(1, "agent worker assigned group=901 node=1 generation=")
        host.wait_for(3, "agent placement verified")
        receipts.append(host.create_job(1, "after rollback"))
        for node in (1, 3):
            check_receipts(node)
        host.start(2, "recover", 0)
        host.wait_for(2, "retained the newer committed worker assignment")
        check_receipts(2)
        _, path = receipts[-1]
        cancelled = host.cancel_job(2, path)
        if not cancelled["cancel_requested"] or cancelled["state"] != "cancelled":
            raise AssertionError(
                "the candidate failed to forward to the rolled-back worker"
            )
        if any(
            host.check_read(node, path, 200, cancelled) != cancelled
            for node in (1, 2, 3)
        ):
            raise AssertionError("the mixed cohort lost the forwarded cancellation")
        return len(receipts)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument(
        "--paired-backup",
        action="store_true",
        help="also export a paired backup and recover a cold majority from its retained WALs",
    )
    parser.add_argument(
        "--fresh-backup-openssl",
        type=Path,
        help="also recover onto new disks with offline admissions signed by this OpenSSL 3.5+ executable",
    )
    parser.add_argument(
        "--previous-binary",
        type=Path,
        help="also exercise a rolling upgrade and cold rollback from this build",
    )
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        exercise(args.binary.resolve(), Path(tmp))
    print(
        "Production metadata agent provisioning, quorum loss and cold worker handoff passed."
    )
    if args.paired_backup or args.fresh_backup_openssl:
        with tempfile.TemporaryDirectory() as tmp:
            exercise_paired_backup(
                args.binary.resolve(),
                Path(tmp),
                fresh_openssl=args.fresh_backup_openssl,
            )
        print(
            "A cold majority recovered both projections and replayed post-backup writes."
        )
    if args.fresh_backup_openssl:
        print(
            "Two fresh metadata processes admitted by signed receipts recovered at the backup cut."
        )
    if args.previous_binary:
        with tempfile.TemporaryDirectory() as tmp:
            count = exercise_rolling(
                args.binary.resolve(), args.previous_binary.resolve(), Path(tmp)
            )
        print(
            f"Rolling upgrade and cold previous-build majority recovered {count} acknowledged jobs."
        )
