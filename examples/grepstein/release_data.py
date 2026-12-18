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

# /// script
# requires-python = ">=3.11"
# dependencies = ["pyarrow>=18,<24", "google-cloud-storage>=3,<4"]
# ///
"""Build a reviewed snapshot from sealed exports. Upload only by explicit command."""

import argparse
import gzip
import hashlib
import json
import re
import subprocess
import tempfile
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.parquet as pq

RELEASE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}\.[0-9]{1,8}")
HEX = re.compile("[a-f0-9]{64}")
SCHEMAS = {
    "documents": pa.schema(
        {
            "id": pa.string(),
            "version": pa.string(),
            "generation": pa.uint64(),
            "units": pa.int64(),
            "original": pa.string(),
        }
    ),
    "units": pa.schema(
        {
            "id": pa.string(),
            "ordinal": pa.int64(),
            "generation": pa.uint64(),
            "page": pa.int64(),
            "text": pa.string(),
            "model": pa.string(),
            "revision": pa.string(),
            "quality": pa.string(),
            "verified": pa.bool_(),
            "start_ms": pa.uint64(),
            "end_ms": pa.uint64(),
            "timing": pa.string(),
            "generated": pa.bool_(),
        }
    ),
    "corrections": pa.schema(
        {
            "id": pa.string(),
            "version": pa.string(),
            "page": pa.int64(),
            "text": pa.string(),
        }
    ),
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def write(path, obj):
    path.write_text(json.dumps(obj, sort_keys=True, indent=2, allow_nan=False) + "\n")


class Part:
    def __init__(self, root, name, kind):
        self.root, self.prefix, self.kind = root, name + "-" + kind, kind
        self.rows = []
        self.size = self.number = 0

    def add(self, row):
        row = {k: row[k] for k in SCHEMAS[self.kind].names}
        self.rows.append(row)
        self.size += sum(len(v.encode()) for v in row.values() if isinstance(v, str))
        if self.size >= 16 << 20 or len(self.rows) >= 16384:
            self.flush()

    def flush(self):
        if not self.rows:
            return
        base = self.root / f"{self.prefix}-{self.number:06d}"
        table = pa.Table.from_pylist(self.rows, schema=SCHEMAS[self.kind])
        pq.write_table(table, base.with_suffix(".parquet"), compression="zstd")
        with gzip.GzipFile(filename=str(base) + ".jsonl.gz", mode="wb", mtime=0) as f:
            for row in self.rows:
                f.write((json.dumps(row, ensure_ascii=False) + "\n").encode())
        self.rows.clear()
        self.size = 0
        self.number += 1


def package_collection(root, item, originals, release):
    name = item["collection"]
    require(re.fullmatch("[a-z][a-z0-9_-]{0,31}", name), "invalid collection")
    src = Path(item["spool"])
    meta = json.loads((src / "complete.json").read_text())
    require(
        meta["publication"] == item["publication"]
        and HEX.fullmatch(meta["publication"]),
        "inventory changed",
    )
    require(meta["profile"] in ("pdf", "images", "transcription"), "unknown media")
    require(sha(src / "inventory.jsonl") == meta["inventory"], "inventory checksum")
    docs, units, corrections = [Part(root, name, k) for k in SCHEMAS]
    counts = Counter(
        records=0, units=0, nonempty_units=0, corrections=0, needs_review=0, failed=0
    )
    with (src / "inventory.jsonl").open() as inventory:
        for line in inventory:
            key = json.loads(line)
            require(HEX.fullmatch(key), "invalid inventory key")
            rec = json.loads((src / (key + ".json")).read_text())
            require(
                hashlib.sha256(rec["id"].encode()).hexdigest() == key, "ID mismatch"
            )
            q = rec["qualification"]
            locator = urlsplit(rec["original"])
            require(
                locator.scheme == "gs"
                and locator.netloc == item["bucket"]
                and re.fullmatch(
                    r"/objects/sha256/[a-f0-9]{64}\.[a-z0-9]{1,8}", locator.path
                )
                and re.fullmatch(r"generation=[1-9][0-9]*", locator.query),
                "invalid original",
            )
            originals.write(json.dumps(rec["original"]) + "\n")
            counts["records"] += 1
            counts["needs_review"] += q["page_quality"]["needs_review"]
            counts["failed"] += q["ocr_failed"]
            counts["pages"] += q["pages"]
            counts["transcript_segments"] += q["transcript_segments"]
            counts["grounded_blocks"] += q["grounded_blocks"]
            require(
                q["records"] == 1
                and q["units"] > 0
                and not q["incomplete_units"]
                and not q["ocr_failed"],
                "unqualified record",
            )
            docs.add(
                {
                    "id": rec["id"],
                    "version": rec["version"],
                    "generation": rec["generation"],
                    "units": q["units"],
                    "original": f"https://data.grepstein.io/releases/{release}"
                    + locator.path,
                }
            )
            digest = hashlib.sha256()
            number = 0
            with (src / (key + ".jsonl")).open("rb") as source:
                for number, raw in enumerate(source, 1):
                    digest.update(raw)
                    row = json.loads(raw)
                    require(
                        row["id"] == rec["id"]
                        and row["generation"] == rec["generation"]
                        and row["ordinal"] == number,
                        "unit mismatch",
                    )
                    counts["units"] += 1
                    counts["nonempty_units"] += bool(row["text"].strip())
                    units.add(dict(row, generated=meta["profile"] == "images"))
                    if row["correction"]:
                        counts["corrections"] += 1
                        corrections.add(
                            {
                                "id": rec["id"],
                                "version": rec["version"],
                                "page": row["page"],
                                "text": row["correction"],
                            }
                        )
            require(
                number == q["units"] and digest.hexdigest() == rec["digest"],
                "incomplete unit file",
            )
    require(counts["records"] == meta["records"] > 0, "incomplete inventory")
    for stream in (docs, units, corrections):
        stream.flush()
    return dict(
        counts,
        collection=name,
        profile=meta["profile"],
        artifact=meta["artifact"],
        publication=meta["publication"],
        qualified_at=meta["at"],
    )


def describe(path):
    return {"name": path.name, "bytes": path.stat().st_size, "sha256": sha(path)}


def build(config, out):
    release = config["release"]
    require(RELEASE.fullmatch(release) and config["collections"], "invalid release")
    names = [item["collection"] for item in config["collections"]]
    require(len(set(names)) == len(names), "duplicate collection")
    out.mkdir(parents=True, exist_ok=True)
    target = out / release
    require(not target.exists(), "release exists")
    with tempfile.TemporaryDirectory(dir=out) as stage:
        private = Path(stage)
        root = private / "files"
        root.mkdir()
        with (private / "originals.jsonl").open("w") as originals:
            totals = [
                package_collection(root, item, originals, release)
                for item in config["collections"]
            ]
        coverage = {"at": datetime.now(UTC).isoformat(), "collections": totals}
        write(root / "coverage.json", coverage)
        write(
            root / "schema.json",
            {
                k: {field.name: str(field.type) for field in v}
                for k, v in SCHEMAS.items()
            },
        )
        files = [describe(p) for p in sorted(root.iterdir())]
        (root / "checksums.sha256").write_text(
            "".join(f"{f['sha256']}  {f['name']}\n" for f in files)
        )
        files.append(describe(root / "checksums.sha256"))
        write(
            root / "manifest.json",
            {
                "schema_version": 1,
                "release": release,
                "previous": config.get("previous"),
                "notes": config["notes"],
                "files": files,
                "coverage": coverage,
            },
        )
        write(
            private / "approval.json",
            {
                "manifest": sha(root / "manifest.json"),
                "originals": sha(private / "originals.jsonl"),
            },
        )
        private.rename(target)
    return sha(target / "approval.json")


def publish(root, bucket, approval):
    from google.api_core.exceptions import NotFound
    from google.cloud import storage

    require(
        RELEASE.fullmatch(root.name) and sha(root / "approval.json") == approval,
        "approval mismatch",
    )
    data = json.loads((root / "approval.json").read_text())
    files = root / "files"
    require(
        sha(files / "manifest.json") == data["manifest"]
        and sha(root / "originals.jsonl") == data["originals"],
        "changed export",
    )
    manifest = json.loads((files / "manifest.json").read_text())
    require(manifest["release"] == root.name, "release mismatch")
    client = storage.Client()
    destination = client.bucket(bucket)
    catalog = destination.blob("releases.json")
    try:
        catalog.reload()
        generation = catalog.generation
        index = json.loads(catalog.download_as_bytes(if_generation_match=generation))
    except NotFound:
        generation = 0
        index = {"releases": []}
    require(
        root.name not in index["releases"]
        and root.name not in index.get("withdrawn", [])
        and manifest["previous"] == index.get("latest"),
        "stale or duplicate release",
    )
    # Bind partially uploaded membership markers to exactly one reviewed build.
    lock = destination.blob(f"releases/{root.name}/_approval")
    if not lock.exists():
        lock.upload_from_string(approval, if_generation_match=0)
    require(lock.download_as_bytes() == approval.encode(), "release approval changed")
    with (root / "originals.jsonl").open() as originals:
        for line in originals:
            u = urlsplit(json.loads(line))
            require(u.netloc != bucket, "release and original bucket must differ")
            key = u.path.lstrip("/")
            gen = int(u.query.split("=")[1])
            src = client.bucket(u.netloc)
            blob = src.blob(key, generation=gen)
            blob.reload()
            existing = destination.get_blob(key)
            if existing is None:
                existing = src.copy_blob(
                    blob, destination, key, source_generation=gen, if_generation_match=0
                )
            require(
                existing.crc32c == blob.crc32c and existing.size == blob.size,
                "original mismatch",
            )
            marker = destination.blob(f"releases/{root.name}/{key}")
            if not marker.exists():
                marker.upload_from_string(b"", if_generation_match=0)
    for entry in manifest["files"] + [describe(files / "manifest.json")]:
        path = files / entry["name"]
        require(describe(path) == entry, "changed file")
        key = f"releases/{root.name}/{path.name}"
        obj = destination.get_blob(key)
        if obj is None:
            obj = destination.blob(key)
            obj.metadata = {"sha256": entry["sha256"]}
            obj.upload_from_filename(
                str(path), if_generation_match=0, checksum="crc32c"
            )
            obj.reload()
        require(
            obj.size == entry["bytes"]
            and (obj.metadata or {}).get("sha256") == entry["sha256"],
            "conflicting upload",
        )
    index["releases"].insert(0, root.name)
    index["latest"] = root.name
    catalog.upload_from_string(
        json.dumps(index),
        content_type="application/json",
        if_generation_match=generation,
    )


def withdraw(destination, release, generation):
    require(RELEASE.fullmatch(release), "invalid release")
    catalog = destination.blob("releases.json")
    index = json.loads(catalog.download_as_bytes(if_generation_match=generation))
    require(release in index["releases"], "unknown release")
    index["releases"].remove(release)
    index.setdefault("withdrawn", []).append(release)
    index["latest"] = next(iter(index["releases"]), None)
    catalog.upload_from_string(
        json.dumps(index),
        content_type="application/json",
        if_generation_match=generation,
    )


def audit(destination, path, approval, generation):
    raw = path.read_bytes()
    require(
        len(raw) <= 1 << 20 and hashlib.sha256(raw).hexdigest() == approval,
        "invalid audit approval",
    )
    data = json.loads(raw)
    require(
        set(data) == {"at", "collections"} and 1 <= len(data["collections"]) <= 4,
        "invalid audit",
    )
    datetime.fromisoformat(data["at"])
    for row in data["collections"]:
        require(
            re.fullmatch("[a-z][a-z0-9_-]{0,31}", row["collection"])
            and HEX.fullmatch(row["publication"])
            and re.fullmatch("document_units_[a-z0-9_]+", row["artifact"]),
            "invalid audit binding",
        )
        require(
            all(
                k in {"collection", "publication", "artifact"}
                or (
                    isinstance(v, int)
                    and v >= 0
                    and re.fullmatch("[a-z0-9_]{1,100}", k)
                )
                for k, v in row.items()
            ),
            "unexpected audit field",
        )
        require(
            row["qualified_records"] + row["unverified_records"]
            == row["published_records"],
            "inconsistent coverage",
        )
    destination.blob("coverage.json").upload_from_string(
        raw, content_type="application/json", if_generation_match=generation
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    subs = parser.add_subparsers(required=True, dest="action")
    create = subs.add_parser("build")
    create.add_argument("config", type=Path)
    create.add_argument("output", type=Path)
    upload = subs.add_parser("publish")
    upload.add_argument("directory", type=Path)
    upload.add_argument("--bucket", required=True)
    upload.add_argument("--approval", required=True)
    for name in ("withdraw", "audit"):
        cmd = subs.add_parser(name)
        cmd.add_argument("--bucket", required=True)
        cmd.add_argument("--generation", required=True, type=int)
        if name == "audit":
            cmd.add_argument("file", type=Path)
            cmd.add_argument("--approval", required=True)
        else:
            cmd.add_argument("release")
            cmd.add_argument("--project", required=True)
            cmd.add_argument("--url-map", required=True)
    args = parser.parse_args()
    if args.action == "build":
        print(build(json.loads(args.config.read_text()), args.output))
    elif args.action == "publish":
        publish(args.directory, args.bucket, args.approval)
    else:
        from google.cloud import storage

        destination = storage.Client().bucket(args.bucket)
        if args.action == "audit":
            audit(destination, args.file, args.approval, args.generation)
        else:
            withdraw(destination, args.release, args.generation)
            subprocess.run(
                [
                    "gcloud",
                    "compute",
                    "url-maps",
                    "invalidate-cdn-cache",
                    args.url_map,
                    "--project=" + args.project,
                    "--host=data.grepstein.io",
                    "--path=/releases/" + args.release + "/*",
                ],
                check=True,
            )
