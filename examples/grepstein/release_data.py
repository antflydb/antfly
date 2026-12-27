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
from collections import Counter, deque
from concurrent.futures import ThreadPoolExecutor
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


CAPTION_SCHEMA = (
    SCHEMAS["units"]
    .append(pa.field("regions_json", pa.string()))
    .append(pa.field("caption_method", pa.string()))
)


class Part:
    def __init__(self, root, name, kind, visual=False):
        self.schema = SCHEMAS[kind]
        if visual and kind == "units":
            self.schema = CAPTION_SCHEMA
        self.root, self.prefix, self.kind = root, name + "-" + kind, kind
        self.rows = []
        self.size = self.number = 0

    def add(self, row):
        row = {k: row[k] for k in self.schema.names}
        self.rows.append(row)
        self.size += sum(len(v.encode()) for v in row.values() if isinstance(v, str))
        if self.size >= 16 << 20 or len(self.rows) >= 16384:
            self.flush()

    def flush(self):
        if not self.rows:
            return
        base = self.root / f"{self.prefix}-{self.number:06d}"
        table = pa.Table.from_pylist(self.rows, schema=self.schema)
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
    lock = src / ".lock"
    lock.mkdir(mode=0o700)
    try:
        return package_locked(root, item, originals, release, name, src)
    finally:
        lock.rmdir()


def package_locked(root, item, originals, release, name, src):
    meta = json.loads((src / "complete.json").read_text())
    require(
        meta["publication"] == item["publication"]
        and HEX.fullmatch(meta["publication"]),
        "inventory changed",
    )
    require(
        re.fullmatch("document_units_[a-z0-9_]{1,48}", meta["artifact"]),
        "invalid artifact",
    )
    require(
        meta["profile"] in ("pdf", "images", "transcription", "captions"),
        "unknown media",
    )
    visual = meta["profile"] == "captions"
    require(
        visual == meta["artifact"].startswith("document_units_captions_"),
        "caption binding mismatch",
    )
    require(sha(src / "inventory.jsonl") == meta["inventory"], "inventory checksum")
    docs, units, corrections = [Part(root, name, k, visual) for k in SCHEMAS]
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
            outcomes = Counter()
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
                    if visual:
                        require(
                            row.get("generated") is True
                            and row.get("caption_method")
                            in (
                                ("visual_description", "visual_page_description")
                                if row["text"]
                                else ("visual_skipped", "visual_abstained")
                            )
                            and not row["verified"]
                            and not row["correction"],
                            "invalid generated evidence",
                        )
                        method = row["caption_method"]
                        outcome = {
                            "visual_skipped": "skipped_pages",
                            "visual_abstained": "abstained_pages",
                        }.get(method, "captioned_pages")
                        outcomes[outcome] += 1
                        row["regions_json"] = json.dumps(row.get("regions", []))
                    units.add(
                        dict(row, generated=visual or meta["profile"] == "images")
                    )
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
            if visual:
                for field in ("captioned_pages", "abstained_pages", "skipped_pages"):
                    require(
                        outcomes[field] == q.get(field, 0),
                        "inconsistent caption coverage",
                    )
                    counts[field] += outcomes[field]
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
    require(
        len(config["collections"]) <= 4
        and isinstance(config["notes"], str)
        and (config.get("previous") is None or RELEASE.fullmatch(config["previous"])),
        "invalid manifest",
    )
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
        schemas = dict(SCHEMAS)
        if any(item["profile"] == "captions" for item in totals):
            schemas["caption_units"] = CAPTION_SCHEMA
        write(
            root / "schema.json",
            {
                k: {field.name: str(field.type) for field in v}
                for k, v in schemas.items()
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
        require(
            (root / "manifest.json").stat().st_size <= 8 << 20,
            "manifest exceeds public API limit",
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


def copy_original(client, destination, release, locator):
    from google.api_core.exceptions import PreconditionFailed

    u = urlsplit(locator)
    require(u.netloc != destination.name, "release and original bucket must differ")
    key = u.path.lstrip("/")
    gen = int(u.query.split("=")[1])
    blob = client.bucket(u.netloc).blob(key, generation=gen)
    blob.reload()
    existing = destination.get_blob(key)
    if existing is None:
        existing = destination.blob(key)
        token = None
        try:
            while True:
                token, _, _ = existing.rewrite(
                    blob,
                    token=token,
                    if_generation_match=0,
                    if_source_generation_match=gen,
                )
                if token is None:
                    break
        except PreconditionFailed:
            # Another release or page window may have finished the same copy.
            existing.reload()
    require(
        blob.crc32c
        and existing.crc32c == blob.crc32c
        and existing.size == blob.size
        and blob.size > 0,
        "original mismatch",
    )
    marker = destination.blob(f"releases/{release}/{key}")
    try:
        marker.upload_from_string(b"", if_generation_match=0)
    except PreconditionFailed:
        # The immutable release lock binds prior markers to this approval.
        require(marker.exists(), "membership conflict")


def copy_inventory(client, destination, release, source):
    # Adjacent page windows usually share an original. Bound both queued
    # work and duplicate tracking independently of the number of records.
    previous = None
    pending = deque()
    with ThreadPoolExecutor(max_workers=8) as pool:
        for line in source:
            if line == previous:
                continue
            previous = line
            if len(pending) == 16:
                pending.popleft().result()
            pending.append(
                pool.submit(
                    copy_original, client, destination, release, json.loads(line)
                )
            )
        for task in pending:
            task.result()


def publish(root, bucket, approval):
    # Capture the reviewed locator stream before any writes. A changed
    # original must never create a public membership marker, even on retry.
    with tempfile.TemporaryFile(dir=root) as inventory:
        with (root / "originals.jsonl").open("rb") as src:
            digest = hashlib.sha256()
            while block := src.read(1 << 20):
                inventory.write(block)
                digest.update(block)
        inventory.seek(0)
        publish_verified(root, bucket, approval, inventory, digest.hexdigest())


def publish_verified(root, bucket, approval, inventory, inventory_digest):
    from google.api_core.exceptions import NotFound
    from google.cloud import storage

    raw = (root / "approval.json").read_bytes()
    require(
        RELEASE.fullmatch(root.name) and hashlib.sha256(raw).hexdigest() == approval,
        "approval mismatch",
    )
    data = json.loads(raw)
    files = root / "files"
    manifest_bytes = (files / "manifest.json").read_bytes()
    require(
        hashlib.sha256(manifest_bytes).hexdigest() == data["manifest"]
        and inventory_digest == data["originals"],
        "changed export",
    )
    manifest = json.loads(manifest_bytes)
    require(manifest["release"] == root.name, "release mismatch")
    entries = [
        *manifest["files"],
        {
            "name": "manifest.json",
            "bytes": len(manifest_bytes),
            "sha256": data["manifest"],
        },
    ]
    for entry in entries:
        name = entry["name"]
        require(
            Path(name).name == name and describe(files / name) == entry, "changed file"
        )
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
    copy_inventory(client, destination, root.name, inventory)
    for entry in entries:
        path = files / entry["name"]
        key = f"releases/{root.name}/{path.name}"
        obj = destination.get_blob(key)
        if obj is None:
            # Upload precisely the bytes hashed, one bounded partition at a time.
            content = path.read_bytes()
            require(
                hashlib.sha256(content).hexdigest() == entry["sha256"], "changed file"
            )
            obj = destination.blob(key)
            obj.metadata = {"sha256": entry["sha256"]}
            obj.upload_from_string(
                content,
                content_type="application/octet-stream",
                if_generation_match=0,
                checksum="crc32c",
            )
            obj.reload()
        require(
            obj.size == entry["bytes"]
            and (obj.metadata or {}).get("sha256") == entry["sha256"],
            "conflicting upload",
        )
    index["releases"].insert(0, root.name)
    index["latest"] = root.name
    payload = json.dumps(index, separators=(",", ":"))
    # Reserve room for adding the withdrawn list even at the catalog limit.
    require(len(payload) <= (1 << 20) - 32, "catalog exceeds origin limit")
    catalog.upload_from_string(
        payload,
        content_type="application/json",
        if_generation_match=generation,
    )


def withdraw(destination, release, generation):
    require(RELEASE.fullmatch(release), "invalid release")
    catalog = destination.blob("releases.json")
    index = json.loads(catalog.download_as_bytes(if_generation_match=generation))
    # A failed cache purge can be retried with the current catalog generation.
    if release in index.get("withdrawn", []) and release not in index["releases"]:
        return
    require(release in index["releases"], "unknown release")
    index["releases"].remove(release)
    index.setdefault("withdrawn", []).append(release)
    index["latest"] = next(iter(index["releases"]), None)
    payload = json.dumps(index, separators=(",", ":"))
    require(len(payload) <= 1 << 20, "catalog exceeds origin limit")
    catalog.upload_from_string(
        payload,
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
    seen = set()
    counters = {
        "inventory_files",
        "prepared_files",
        "source_bytes",
        "published_records",
        "qualified_records",
        "unverified_records",
        "qualified_units",
        "pending_records",
        "observed_ocr_failures",
        "needs_review",
        "unknown_quality",
        "qualified_pages",
        "transcript_segments",
        "grounded_blocks",
    }
    for row in data["collections"]:
        require(row["collection"] not in seen, "duplicate collection")
        seen.add(row["collection"])
        indexes = {
            row["artifact"] + "_index_complete",
            row["artifact"].replace("document_units_", "document_chunks_", 1)
            + "_index_complete",
        }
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
                    (k in counters and type(v) is int and v >= 0)
                    or (k in indexes and type(v) is bool)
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
