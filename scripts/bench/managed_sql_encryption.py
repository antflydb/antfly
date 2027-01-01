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

"""Verify embedded managed SQL work and optionally time warm SELECTs.

Run in a checkout with the SDK test requirements. Supply an independently
recorded library digest. The controller building a release is responsible
for verifying ReleaseFast, stripping and the source manifest. Use --check
for a correctness run without timings. No result values, plans, keyring
paths or credentials are included in the report.

Each UNION ALL query scans the table twice. The public projection sums
the fixture's declared width and the private projection sums octet_length(notes).
Both return the same per-visit counts and byte totals. Work counters sum
both arms. Timings include fetching the grouped result without raw notes.
"""

import argparse
import json
import os
import secrets
import statistics
import sys
import tempfile
import time
from dataclasses import dataclass
from functools import partial
from pathlib import Path

from lite_backup_encryption import archive_sha256, generation_guard


@dataclass(frozen=True)
class Case:
    name: str
    sql: str
    expected: list
    opened: int
    parameters: tuple = ()
    indexed: bool = False
    rows_per_arm: int | None = None
    shared_input: bool = False
    join_inputs: tuple[tuple[str, int], ...] = ()


def cases(count, width):
    # The private bytes are unique. Two of three join partners
    # repeat a public key, exercising multiplicity.
    def key(i):
        return f"r{i:06d}"

    def projection(indices):
        return [[key(i), str(width)] for i in indices]

    contact = "SELECT r._id, octet_length(r.notes) FROM reports r "
    ordered = (
        contact
        + "WHERE r._id >= 'r000000' AND r._id < 's' AND r.visits = $1 ORDER BY r._id"
    )
    matches = range(3, count, 128)
    for indexed in (False, True):
        yield Case(
            "index_allowed" if indexed else "index_denied",
            ordered,
            projection(matches),
            len(matches),
            (3,),
            indexed,
        )
    yield Case("public_miss", ordered, [], 0, (128,))
    top = sorted(range(count), key=lambda i: (-(i % 128), i))[:12]
    yield Case(
        "ranked",
        contact + "ORDER BY r.visits DESC, r._id LIMIT 12",
        projection(top),
        len(top),
    )
    partners = (0, 1, 128)
    selected = [i for i in range(count) if i % 128 in {0, 1}]
    expected = [
        [key(i), key(j), str(width)]
        for i in selected
        for j in partners
        if i % 128 == j % 128
    ]
    yield Case(
        "public_join",
        "SELECT a._id,b._id,octet_length(a.notes) FROM reports a JOIN reports b "
        "ON a.visits=b.visits WHERE b._id IN ('r000000','r000001','r000128') "
        "AND octet_length(a.notes)>0 ORDER BY a._id,b._id",
        expected,
        len(selected),
        join_inputs=(("scan", len(selected)), ("sparse", 0)),
    )
    yield Case(
        "private_join",
        "SELECT COUNT(*) FROM reports a JOIN reports b ON a.notes=b.notes",
        [[str(count)]],
        2 * count,
        join_inputs=(("scan", count), ("scan", count)),
    )
    yield Case(
        "private_group",
        "SELECT octet_length(r.notes),COUNT(*) FROM reports r GROUP BY octet_length(r.notes)",
        [[str(width), str(count)]],
        count,
    )
    # Both aggregates share one public filter. The owner opens the
    # private value once per matching row even when both inputs need it.
    yield Case(
        "aggregate_filter",
        "SELECT count(notes) FILTER (WHERE visits=$1), "
        "sum(octet_length(notes)) FILTER (WHERE visits=$1) FROM reports",
        [[str(len(matches)), str(len(matches) * width)]],
        len(matches),
        (3,),
    )
    yield Case(
        "aggregate_case",
        "SELECT count(CASE WHEN visits=$1 THEN notes END), "
        "sum(CASE WHEN visits=$1 THEN octet_length(notes) END) FROM reports",
        [[str(len(matches)), str(len(matches) * width)]],
        len(matches),
        (3,),
    )
    yield Case(
        "aggregate_intersection",
        "SELECT count(notes) FILTER (WHERE visits=$1), "
        "sum(octet_length(notes)) FILTER (WHERE visits=$1) FROM reports "
        "WHERE visits >= $2",
        [[str(len(matches)), str(len(matches) * width)]],
        len(matches),
        (3, 2),
    )
    # The public equalities name the same input with different parameters.
    # Both can match independently, but no row can contribute to the count.
    yield Case(
        "aggregate_disjoint",
        "SELECT count(notes) FILTER (WHERE visits=$1) FROM reports WHERE visits=$2",
        [["0"]],
        0,
        (3, 5),
    )
    yield Case(
        "aggregate_miss",
        "SELECT count(notes) FILTER (WHERE visits=$1) FROM reports",
        [["0"]],
        0,
        (128,),
    )
    # COUNT(*) needs the shared producer's cardinality even when it
    # requests none of its output columns.
    yield Case(
        "shared_count",
        "WITH q AS MATERIALIZED (SELECT visits,octet_length(notes) AS n "
        "FROM reports) SELECT count(*) FROM q",
        [[str(count)]],
        0,
        rows_per_arm=count,
        shared_input=True,
    )
    # Both arms require the same grant even when the outer projection
    # discards the protected expression. Demand follows positions across
    # the set, so the second arm deliberately uses different names.
    union = (
        " FROM (SELECT a.visits AS bucket, CAST($1 AS INTEGER) AS declared_bytes, "
        "octet_length(a.notes) AS note_bytes FROM reports a UNION ALL "
        "SELECT b.visits AS other_bucket, CAST($1 AS INTEGER) AS other_declared, "
        "octet_length(b.notes) AS other_size FROM reports b) q "
        "GROUP BY q.bucket ORDER BY q.bucket"
    )
    # Preserve UNION ALL multiplicity and the last partial cycle. Aggregating
    # on the server bounds both SDK responses to at most 128 small rows.
    totals = []
    for bucket in range(min(count, 128)):
        rows = 2 * len(range(bucket, count, 128))
        totals.append([str(bucket), str(rows), str(rows * width)])
    for name, column, opened in (
        ("union_all_public", "declared_bytes", 0),
        ("union_all_private", "note_bytes", 2 * count),
    ):
        yield Case(
            name,
            f"SELECT q.bucket, COUNT(*), SUM(q.{column})" + union,
            totals,
            opened,
            (width,),
            rows_per_arm=count,
        )
    # Both references read one materialized producer. Only the second
    # reference can require the private input. The first reference must
    # neither suppress its sibling's demand nor force unused decryption.
    for name, column, opened in (
        ("shared_private", "note_bytes", count),
        ("shared_public", "declared_bytes", 0),
    ):
        yield Case(
            name,
            "WITH cached AS MATERIALIZED (SELECT visits AS bucket, "
            "CAST($1 AS INTEGER) AS declared_bytes, octet_length(notes) AS note_bytes "
            "FROM reports) SELECT q.bucket, COUNT(*), SUM(q.n) "
            "FROM (SELECT bucket,declared_bytes AS n FROM cached UNION ALL "
            f"SELECT bucket,{column} AS bytes FROM cached) q "
            "GROUP BY q.bucket ORDER BY q.bucket",
            totals,
            opened,
            (width,),
            rows_per_arm=count,
            shared_input=True,
        )

    # Correlation is per outer row. Both references need the computed
    # public value. The producer's private column stays out of the scan.
    yield Case(
        "lateral_public",
        "SELECT d.v FROM (VALUES(1),(2)) p(n) CROSS JOIN LATERAL "
        "(WITH q AS MATERIALIZED (SELECT visits+p.n AS v,notes FROM reports "
        "WHERE visits=p.n) SELECT v FROM q UNION ALL SELECT v FROM q) d "
        "ORDER BY d.v",
        [[str(2 * i)] for i in (1, 2) for _ in range(2 * len(range(i, count, 128)))],
        0,
    )


def counters(plan, case):
    profile = json.loads(plan)["runtime"]
    if (
        profile.get("nodes_omitted") is not False
        or type(profile.get("result_rows")) is not int
        or profile["result_rows"] != len(case.expected)
    ):
        raise ValueError(f"{case.name} has an incomplete execution profile")
    scans = []
    paths = []
    for node in profile["nodes"]:
        access = node.get("managed_access")
        work = node.get("managed_work")
        if access is None and work is None:
            continue
        if not isinstance(access, dict) or not isinstance(work, dict):
            raise ValueError(f"{case.name} has unpaired managed access and work")
        path = access.get("path")
        if path not in ("point", "sparse", "range", "scan", "empty", "public_index"):
            raise ValueError(f"{case.name} has an unknown managed access path")
        scans.append(node)
        paths.append(path)
    if not scans or ("public_index" in paths) != case.indexed:
        raise ValueError(f"{case.name} chose unexpected paths {paths}")
    work = dict.fromkeys(
        (
            "records_examined",
            "owner_pages",
            "primary_lookups",
            "projected_bytes",
            "decrypted_cells",
        ),
        0,
    )
    for node in scans:
        for name in work:
            value = node["managed_work"][name]
            if type(value) is not int or value < 0:
                raise ValueError(f"{case.name} did not report {name}")
            work[name] += value
    if work["decrypted_cells"] != case.opened:
        raise ValueError(
            f"{case.name} decrypted {work['decrypted_cells']} cells, expected {case.opened}"
        )
    # The optimizer can change build order. Bind each disclosure count to
    # its access path so extra opens on one input cannot cancel missing opens
    # on another, even if both use the same path.
    opened = [node["managed_work"]["decrypted_cells"] for node in scans]
    if case.join_inputs:
        if sorted(zip(paths, opened, strict=True)) != sorted(case.join_inputs):
            raise ValueError(f"{case.name} has unexpected join input work")
    elif case.rows_per_arm is None and len(scans) != 1:
        raise ValueError(f"{case.name} has unexpected scan count")
    work["decrypted_cells_per_scan"] = opened
    if case.rows_per_arm is not None:
        # Use delivered scan rows to detect missing or duplicated arms. A
        # byte-limited native page can examine one row that does not fit,
        # then re-examine it on the next page without opening its cells.
        inputs = 1 if case.shared_input else 2
        if len(scans) != inputs:
            raise ValueError(f"{case.name} has unexpected per-arm work {len(scans)}")
        for node in scans:
            arm = node["managed_work"]
            rows = node.get("rows")
            if (
                type(rows) is not int
                or rows != case.rows_per_arm
                or not rows <= arm["records_examined"] < rows + arm["owner_pages"]
                or inputs * arm["decrypted_cells"] != case.opened
            ):
                raise ValueError(f"{case.name} has unexpected per-arm work")
        work["rows_per_arm"] = case.rows_per_arm
    for name in ("retained_peak_bytes", "spill_written_bytes"):
        value = profile[name]
        if type(value) is not int or value < 0:
            raise ValueError(f"{case.name} did not report {name}")
        work[name] = value
    return {"result_rows": profile["result_rows"], "paths": paths, **work}


def verify(table, case, issue, trials):
    def select(proof, sql):
        return table.select(proof, sql, list(case.parameters), decrypt=True)["rows"]

    # Keep the independent work profile out of the timed path.
    (raw,) = select(
        issue(), "EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON, COSTS OFF) " + case.sql
    )[0]
    report = counters(raw, case)
    samples = []
    for index in range(trials + 1):
        # The fixture signs short-lived grants. Refresh before timing
        # each call so long data loads and earlier trials cannot age them.
        proof = issue()
        start = time.perf_counter_ns()
        actual = select(proof, case.sql)
        elapsed = time.perf_counter_ns() - start
        if actual != case.expected:
            raise ValueError(f"unexpected result for {case.name}")
        if index:
            samples.append(elapsed)
    if samples:
        report.update(select_ns=samples, median_ns=statistics.median(samples))
    return report


def run(args, directory, check):
    from test_file_encryption import write_ring
    from test_protected_tables import _indexed_report_schema, _proof

    import antfly_embedded as af
    from antfly_embedded import _ffi

    if not os.path.samefile(_ffi.load_library()._name, args.library):
        raise ValueError("loaded SDK differs from the pinned benchmark input")
    check()
    scratch = directory / "scratch"
    scratch.mkdir(mode=0o700)
    secret = secrets.token_bytes(32)
    limits = {
        "memory_bytes": 32 * 1024 * 1024,
        "result_rows": 4096,
        "encrypted_spill": {"directory": str(scratch), "max_bytes": 512 * 1024 * 1024},
    }
    options = {
        "database": "main",
        "issuer": "hospital",
        "auth_revision": 7,
        "catalog_epoch": 4,
        "file_keyring": str(write_ring(directory / "file.keys")),
        "field_keyring": str(write_ring(directory / "field.keys")),
        "sql_limits": limits,
    }
    report = {}
    with af.open(directory / "data", storage=af.Storage.DIRECTORY) as db:
        db.configure_protected_tables(options, signing_secret=secret)
        (reader, writer, decryptor, index_reader), schema = _indexed_report_schema()
        db.create_table("reports", schema)
        table = db.protected_table("reports")
        policy = table.policy()["policy"]
        for i in range(args.rows):
            write = _proof(secret, policy, [writer], "write", relational=True)
            note = i.to_bytes(8, "big") + secrets.token_bytes(args.payload_bytes - 8)
            table.put(write, f"r{i:06d}", {"visits": i % 128}, private_bytes=note)
        for case in cases(args.rows, args.payload_bytes):
            grants = [reader, decryptor] + ([index_reader] if case.indexed else [])
            read = partial(_proof, secret, policy, grants, "read", relational=True)
            check()
            report[case.name] = verify(
                table, case, read, 0 if args.check else args.trials
            )
            if any(scratch.iterdir()):
                raise ValueError(f"{case.name} retained temporary files after close")
    if (
        report["index_allowed"]["records_examined"]
        >= report["index_denied"]["records_examined"]
    ):
        raise ValueError("the granted selective index did not reduce record visits")
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--library", type=Path, required=True)
    parser.add_argument("--sha256", required=True)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=4096)
    parser.add_argument("--payload-bytes", type=int, default=1024)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    if not (
        129 <= args.rows <= 16384
        and 8 <= args.payload_bytes <= 32768
        and 1 <= args.trials <= 50
    ):
        parser.error(
            "use 129–16384 rows, 8–32768 bytes per private value and 1–50 trials"
        )
    if args.rows * args.payload_bytes > 32 * 1024 * 1024:
        parser.error("synthetic input exceeds 32 MiB of private values")
    args.library = args.library.resolve(strict=True)
    check = generation_guard([args.library], "managed SQL library")
    if archive_sha256(args.library) != args.sha256:
        parser.error("library digest does not match the supplied pin")
    check()
    os.environ["ANTFLY_LIBRARY"] = str(args.library)
    package = Path(__file__).resolve().parents[2] / "py/packages/embedded"
    sys.path[:0] = [str(package / "src"), str(package / "tests")]
    with tempfile.TemporaryDirectory(dir=args.scratch.resolve(strict=True)) as tmp:
        measurements = run(args, Path(tmp), check)
    check()
    if archive_sha256(args.library) != args.sha256:
        raise ValueError("library changed during measurement")
    check()
    print(
        json.dumps(
            {
                "format": "antfly.managed-sql.v1",
                "library_sha256": args.sha256,
                "rows": args.rows,
                "payload_bytes": args.payload_bytes,
                "timed_selects_per_case": 0 if args.check else args.trials,
                "scope": "warm embedded SDK call including binding and fetch, separate EXPLAIN execution",
                "cases": measurements,
            },
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
