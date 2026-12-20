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

"""Smoke-test seed compatibility before creating a million-row snapshot.

Pass the oldest Linux executable first, then each intended reader. The writer
is always tested against itself. Every reader gets a separate copy of the
cleanly stopped synthetic database inside one disposable, offline container.
This checks open and retrieval only. The full driver still checks ordered hits.
"""

import base64
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import shutil
import struct
import subprocess
import sys
import time
import urllib.error
import urllib.request

VECTOR = base64.b64encode(struct.pack("<1536f", 1.0, *([0.0] * 1535))).decode()


def call(path, data=None):
    req = urllib.request.Request(
        "http://127.0.0.1:8080/db/v1/tables/" + path,
        data=json.dumps(data).encode() if data else None,
        headers={"Content-Type": "application/json"},
    )
    with urllib.request.urlopen(req, timeout=4) as response:
        return json.loads(response.read() or "{}")


def wait(proc, test):
    deadline = time.monotonic() + 25
    err = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"exit {proc.returncode}")
        try:
            if test():
                return
        except urllib.error.HTTPError as e:
            if e.code not in (404, 503):
                raise
            err = e
        except (urllib.error.URLError, TimeoutError) as e:
            err = e
        time.sleep(0.1)
    raise TimeoutError(str(err))


@contextmanager
def server(binary, root):
    with open("/work/server.log", "wb") as log:
        p = subprocess.Popen(
            [
                binary,
                "standalone",
                "--host",
                "127.0.0.1",
                "--port",
                "8080",
                "--auth",
                "false",
                "--health",
                "false",
                "--data-dir",
                str(root.absolute()),
            ],
            stdout=log,
            stderr=log,
        )
        try:
            wait(p, lambda: call("") is not None)
            yield p
        finally:
            if p.poll() is None:
                p.terminate()
                try:
                    p.wait(timeout=20)
                except subprocess.TimeoutExpired:
                    p.kill()
                    p.wait()
                    raise
            if p.returncode:
                raise RuntimeError(f"server exit {p.returncode}")


def verify(p):
    def hits(data):
        r = call("serve/query", data)
        return [h["_id"] for h in r.get("responses", [r])[0]["hits"]["hits"]]

    wait(
        p,
        lambda: (
            hits(
                {
                    "embeddings": {"vec": VECTOR},
                    "indexes": ["vec"],
                    "limit": 1,
                    "fields": [],
                }
            )
            == ["key:1"]
            and hits(
                {"full_text_search": {"field": "body", "match": "item1"}, "limit": 1}
            )
            == ["key:1"]
        ),
    )


def create(seed, writer):
    with server(writer, seed) as p:
        call(
            "serve",
            {
                "num_shards": 1,
                "schema": {
                    "default_type": "row",
                    "document_schemas": {
                        "row": {
                            "schema": {
                                "type": "object",
                                "additionalProperties": True,
                                "properties": {
                                    "body": {
                                        "type": "string",
                                        "x-antfly-types": ["text"],
                                    },
                                    "cohort": {
                                        "type": "string",
                                        "x-antfly-types": ["keyword"],
                                    },
                                },
                            }
                        }
                    },
                },
            },
        )
        call(
            "serve/indexes/vec",
            {
                "name": "vec",
                "type": "embeddings",
                "external": True,
                "dimension": 1536,
                "quantization_bits": 4,
                "distance_metric": "cosine",
            },
        )
        wait(p, lambda: "status" in call("serve/indexes/vec"))
        call(
            "serve/batch",
            {
                "inserts": {
                    "key:1": {
                        "body": "Inventory report item1",
                        "cohort": "scope1",
                        "_embeddings": {"vec": VECTOR},
                    }
                },
                "sync_level": "write",
            },
        )
        verify(p)


def probe(binaries):
    seed = Path("/work/seed")
    create(seed, binaries[0])
    failed = False
    for reader in binaries:
        target = Path("/work/copy")
        shutil.copytree(seed, target)
        result = {"reader": reader, "passed": False}
        try:
            with server(reader, target) as p:
                verify(p)
            result["passed"] = True
        except (RuntimeError, OSError) as e:
            failed = True
            result["error"] = str(e)
            result["diagnostics"] = [
                line
                for line in Path("/work/server.log")
                .read_text(errors="replace")
                .splitlines()
                if "err=" in line or "startup failed" in line
            ][-4:]
        finally:
            shutil.rmtree(target)
        print(json.dumps(result), flush=True)
    return int(failed)


def run(paths):
    if not paths:
        raise SystemExit("usage: vdb_seed_probe.py WRITER [READER ...]")
    args = [
        "docker",
        "run",
        "--rm",
        "--pull=never",
        "-i",
        "--network=none",
        "--read-only",
        "--tmpfs",
        "/work:size=1g",
        "--tmpfs",
        "/tmp:size=128m",
    ]
    binaries = []
    for i, name in enumerate(paths):
        path = Path(name).resolve(strict=True)
        if not path.is_file():
            raise ValueError("expected executable")
        binary = f"/binary-{i}"
        with path.open("rb") as source:
            digest = hashlib.file_digest(source, "sha256").hexdigest()
        print(
            json.dumps({"reader": binary, "sha256": digest, "writer": i == 0}),
            flush=True,
        )
        binaries.append(binary)
        args.extend(["--mount", f"type=bind,src={path},dst={binary},readonly"])
    args.extend(["python:3.12-alpine", "python", "-Bu", "-", *binaries])
    return subprocess.run(args, input=Path(__file__).read_bytes()).returncode


if __name__ == "__main__":
    raise SystemExit((probe if sys.argv[0] == "-" else run)(sys.argv[1:]))
