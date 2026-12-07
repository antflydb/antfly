# SPDX-License-Identifier: Apache-2.0
"""Qualify co-located agent voters using three production metadata processes."""

import argparse
import json
import os
import secrets
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path


def exercise(binary, root):
    sockets = [socket.socket() for _ in range(6)]
    processes = {}
    logs = {}
    cluster = {}
    credentials = {
        "ANTFLY_QUEPAXA_PEER_KEY": secrets.token_hex(32),
        "ANTFLY_INTERNAL_SERVICE_SECRET": secrets.token_hex(32),
        "ANTFLY_INTERNAL_SERVICE_ISSUER": "quepaxa-qualification",
    }
    job_path = "/db/v1/agents/research/jobs/rsj_0123456789abcdef0123456789abcdef"

    def start(node, mode, claim=None, *, incarnation="2" * 32):
        home = root / str(node)
        home.mkdir(exist_ok=True)
        profile = {"group": 901, "incarnation": incarnation, "mode": mode}
        if claim is not None:
            profile["claim_from_generation"] = claim
        path = home / "profile.json"
        path.write_text(json.dumps(profile))
        command = [
            binary,
            "--id",
            str(node),
            "--data-dir",
            str(home),
            "--cluster",
            json.dumps(cluster),
            "--raft-host",
            "127.0.0.1",
            "--raft-port",
            cluster[str(node)]["raft_url"].rsplit(":", 1)[1],
            "--api-host",
            "127.0.0.1",
            "--api-port",
            cluster[str(node)]["orchestration_url"].rsplit(":", 1)[1],
            "--health",
            "false",
            "--auth",
            "false",
            "--quepaxa-agents",
            str(path),
        ]
        logs[node] = home / "process.log"
        with logs[node].open("wb") as log:
            processes[node] = subprocess.Popen(
                command,
                stdout=log,
                stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL,
                env={**os.environ, **credentials},
            )

    def stop(node):
        proc = processes.pop(node)
        proc.kill()
        proc.wait(timeout=15)

    def wait_for(node, text):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            log = logs[node].read_text(errors="replace")
            if text in log:
                return
            if processes[node].poll() is not None:
                break
            time.sleep(0.1)
        raise AssertionError(f"node {node} did not report {text!r}\n{log[-6000:]}")

    def create_job(node):
        jobs_url = (
            cluster[str(node)]["orchestration_url"] + "/db/v1/agents/research/jobs"
        )
        payload = {
            "request": {
                "query": "durable publication",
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

    def check_read(node, expected, accepted=None):
        url = cluster[str(node)]["orchestration_url"] + job_path
        try:
            with urllib.request.urlopen(url, timeout=15) as response:
                status = response.status
                if accepted is not None:
                    row = json.load(response)
                    for field in ("job_id", "created_at_ms", "query"):
                        if row[field] != accepted[field]:
                            raise AssertionError(
                                f"node {node}: acknowledged {field} changed"
                            )
        except urllib.error.HTTPError as err:
            status = err.code
            err.close()
        if status != expected:
            raise AssertionError(f"node {node}: expected HTTP {expected}, got {status}")

    try:
        for sock in sockets:
            sock.bind(("127.0.0.1", 0))
        for idx in range(3):
            peer, admin = sockets[2 * idx : 2 * idx + 2]
            cluster[str(idx + 1)] = {
                "raft_url": f"http://127.0.0.1:{peer.getsockname()[1]}",
                "orchestration_url": f"http://127.0.0.1:{admin.getsockname()[1]}",
            }
        for node in (1, 2, 3):
            for sock in sockets[2 * node - 2 : 2 * node]:
                sock.close()
            start(node, "provision", 0 if node == 2 else None)
            if node == 1:
                wait_for(node, "metadata admin api listening")
                check_read(node, 503)
        for node in processes:
            wait_for(node, "agent placement verified")
            check_read(node, 404)
        wait_for(2, "agent worker assigned group=901 node=2 generation=2")
        # Submit through the designated worker using the public HTTP API.
        # No inference endpoint is needed to accept a queued request.
        accepted, job_path = create_job(2)
        for node in processes:
            check_read(node, 200, accepted)
        stop(1)
        stop(3)
        check_read(2, 503)
        stop(2)
        # A crossed profile must be rejected even if the old quorum is down.
        start(1, "recover", incarnation="3" * 32)
        wait_for(1, "ReplicaManifestMismatch")
        if processes[1].wait(timeout=15) == 0:
            raise AssertionError("foreign voter manifest was accepted")
        del processes[1]
        # Boot the old follower majority first. Its first worker is still the
        # offline node. Claim exactly that generation before bringing it back.
        start(1, "recover")
        start(3, "recover", 2)
        for node in (1, 3):
            wait_for(node, "agent placement verified")
            check_read(node, 200, accepted)
        wait_for(3, "agent worker assigned group=901 node=3 generation=")
        start(2, "recover", 0)
        wait_for(2, "retained the newer committed worker assignment")
        check_read(2, 200, accepted)
        try:
            create_job(2)
        except urllib.error.HTTPError as err:
            with err:
                if err.code != 503:
                    raise
        else:
            raise AssertionError("the retired worker accepted a new job")
        accepted, job_path = create_job(3)
        for node in (1, 2, 3):
            check_read(node, 200, accepted)
    finally:
        for sock in sockets:
            sock.close()
        for node in list(processes):
            stop(node)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as tmp:
        exercise(args.binary.resolve(), Path(tmp))
    print(
        "Production metadata agent provisioning, quorum loss and cold worker handoff passed."
    )
