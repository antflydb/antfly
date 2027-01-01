#!/usr/bin/env python3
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

"""Bounded PostgreSQL oracle for exact source-owned read and document campaigns.

Run with uv run --no-project --with 'psycopg[binary]==3.3.6'
python scripts/generate_sql_postgres_reference.py read (or document).
Requires PostgreSQL 18+ binaries, selected by ANTFLY_PG_BIN or PATH.
Every run owns a temporary server, listening only on its private Unix socket.
Original statement SQL and $n parameters are passed unchanged to RawCursor.
Discovery never changes the implementation ledger. No SQLite fallback exists.
"""

import argparse
from contextlib import contextmanager, nullcontext
from copy import deepcopy
from datetime import date, datetime, time
from decimal import Decimal
import getpass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import shutil
import struct
import subprocess
from tempfile import TemporaryDirectory
from uuid import UUID

from generate_sql_document_reference import SEEDS
from generate_sql_parity_read_reference import EMPTY_CONTRACTS, parameter

ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "zig/pkg/antfly-embedded/src/sql/fixtures"
ROW_LIMIT = 4096

# Independent ordering observers for source cases with non-unique sort keys.
# The actual source statement still executes unchanged. These bounded queries
# expose the entire eligible peer frontier, so LIMIT cannot make PostgreSQL's
# arbitrary tie selection into a false requirement for the native engine.
ORDER_OBSERVERS = {
    "sql-0195": "SELECT id, jsonb_array_length(metadata->'flags') AS flag_count, jsonb_array_length(metadata->'flags') AS order_key FROM usage_records WHERE jsonb_array_length(metadata->'flags') > 0 ORDER BY order_key DESC",
    "sql-0205": "SELECT id, created_at AS order_key FROM usage_records ORDER BY created_at DESC OFFSET 2",
    "sql-0206": "SELECT id, created_at AS order_key FROM usage_records ORDER BY created_at DESC",
    "sql-0233": "SELECT id, ceil(least(amount,quantity,100)) AS order_key FROM usage_records WHERE floor(round(abs(amount-quantity))) > $1 ORDER BY order_key",
    "sql-0238": "SELECT greatest(amount,quantity,0) AS max_amount, least(amount,quantity,100) AS min_amount, least(amount,quantity,100) AS order_key FROM usage_records WHERE greatest(amount,quantity,0) > $1 ORDER BY order_key",
    "sql-0239": "SELECT id, octet_length(status) AS status_bytes, character_length(status) AS order_key FROM usage_records WHERE char_length(status) > $1 ORDER BY order_key DESC",
    "sql-0240": "SELECT id, bit_length(status) AS status_bits, bit_length(status) AS order_key FROM usage_records WHERE bit_length(status) > $1 ORDER BY order_key DESC",
    "sql-0302": "SELECT id, created_at AS order_key FROM usage_records WHERE status = ANY(ARRAY['closed','pending']::text[]) OR status = 'open' AND amount > 20 ORDER BY order_key DESC",
    "sql-1226": "SELECT organization_id, COUNT(*) FILTER (WHERE lower(status) LIKE ANY(ARRAY['op%', 'ready%'])) AS openish_count, COUNT(*) FILTER (WHERE lower(status) LIKE ANY(ARRAY['op%', 'ready%'])) AS order_key FROM usage_records GROUP BY organization_id ORDER BY order_key DESC",
    "sql-1227": "SELECT organization_id, COUNT(*) FILTER (WHERE lower(status) LIKE SOME(ARRAY['op%', 'ready%'])) AS openish_count, COUNT(*) FILTER (WHERE lower(status) LIKE SOME(ARRAY['op%', 'ready%'])) AS order_key FROM usage_records GROUP BY organization_id ORDER BY order_key DESC",
}


def postgres_binary_dir():
    configured = os.environ.get("ANTFLY_PG_BIN")
    binary = Path(configured) if configured else None
    if binary is None:
        located = shutil.which("initdb")
        if located:
            binary = Path(located).parent
        elif Path("/opt/homebrew/opt/postgresql@18/bin/initdb").exists():
            binary = Path("/opt/homebrew/opt/postgresql@18/bin")
        else:
            raise RuntimeError(
                "PostgreSQL 18+ is required; set ANTFLY_PG_BIN (no SQLite fallback)"
            )
    version = subprocess.check_output([binary / "postgres", "--version"], text=True)
    match = re.search(r"PostgreSQL\) (\d+)", version)
    if not match or int(match[1]) < 18:
        raise RuntimeError("PostgreSQL 18+ is required for this campaign")
    return binary


@contextmanager
def postgres(
    *,
    data_parent=None,
    max_prepared_transactions=0,
    logical_replication=False,
    listen_port=None,
    server_env=None,
):
    import psycopg

    if (
        not isinstance(max_prepared_transactions, int)
        or not 0 <= max_prepared_transactions <= 128
    ):
        raise ValueError("max_prepared_transactions must be between 0 and 128")
    if not isinstance(logical_replication, bool):
        raise ValueError("logical_replication must be a boolean")
    if listen_port is not None and (
        type(listen_port) is not int or not 1024 <= listen_port <= 65535
    ):
        raise ValueError("listen_port must be an unprivileged TCP port")
    connection_port = listen_port or 5432
    listen_addresses = "127.0.0.1,::1" if listen_port is not None else ""
    binary = postgres_binary_dir()
    # PostgreSQL limits Unix socket paths. Keep the socket short even when
    # an encrypted fixture has a long or space-containing mount path. Only
    # the socket and its lock may stay here when the caller selects a volume.
    with (
        TemporaryDirectory(prefix="antfly-sql-pg-", dir="/tmp") as sockets,
        (
            TemporaryDirectory(prefix="oracle-", dir=data_parent)
            if data_parent is not None
            else nullcontext(sockets)
        ) as directory,
    ):
        data = Path(directory) / "data"
        subprocess.run(
            [
                binary / "initdb",
                "-D",
                data,
                "--no-locale",
                "--encoding=UTF8",
                "--auth=trust",
            ],
            check=True,
            capture_output=True,
            timeout=30,
        )
        started = False
        try:
            subprocess.run(
                [
                    binary / "pg_ctl",
                    "-D",
                    data,
                    "-l",
                    Path(directory) / "server.log",
                    "-o",
                    f"-k {sockets} -p {connection_port} -c listen_addresses='{listen_addresses}'"
                    + (
                        f" -c max_prepared_transactions={max_prepared_transactions}"
                        if max_prepared_transactions
                        else ""
                    )
                    + (" -c wal_level=logical" if logical_replication else ""),
                    "-w",
                    "start",
                ],
                env=server_env,
                check=True,
                capture_output=True,
                timeout=30,
            )
            started = True
            with psycopg.connect(
                host=sockets,
                port=connection_port,
                user=getpass.getuser(),
                dbname="postgres",
                autocommit=True,
            ) as db:
                # Never execute fixtures against a foreign database, even if
                # inherited libpq service settings redirect a connection.
                actual_data = db.execute("SHOW data_directory").fetchone()[0]
                if Path(actual_data).resolve() != data.resolve():
                    raise RuntimeError(
                        "oracle connection is not the owned temporary server"
                    )
                # Limit reads, recursive execution and accidental lock waits.
                db.execute("SET statement_timeout = '2s'")
                db.execute("SET lock_timeout = '250ms'")
                db.execute("SET work_mem = '4MB'")
                db.execute("SET temp_file_limit = '16MB'")
                db.execute("SET timezone = 'UTC'")
                yield db
        finally:
            if started or (data / "postmaster.pid").exists():
                subprocess.run(
                    [binary / "pg_ctl", "-D", data, "-m", "immediate", "-w", "stop"],
                    check=True,
                    capture_output=True,
                    timeout=30,
                )


def properties(schema):
    return schema["document_schemas"][schema["default_type"]]["schema"]["properties"]


def pg_type(prop):
    kind = prop.get("type")
    if kind == "integer" and "x-antfly-sql-type" in prop:
        return {"int16": "smallint", "int32": "integer", "int64": "bigint"}[
            prop["x-antfly-sql-type"]
        ]
    if kind == "sql_array":
        element = prop.get("x-antfly-sql-type")
        if element not in ARRAY_ELEMENT_TYPES:
            raise ValueError("SQL array columns require an explicit builtin identity")
        return ARRAY_ELEMENT_TYPES[element] + "[]"
    return {
        "integer": "bigint",
        "numeric": "double precision",
        "number": "double precision",
        "boolean": "boolean",
        "text": "text",
        "keyword": "text",
        "string": "text",
        "datetime": "timestamptz",
        "json": "jsonb",
        "object": "jsonb",
        "array": "jsonb",
    }[kind]


def encoded(value):
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        if not value.is_finite():
            raise ValueError("non-finite numeric needs a dedicated wire contract")
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError("non-finite floating point needs a dedicated wire contract")
    if isinstance(value, (datetime, date, time)):
        return value.isoformat()
    if isinstance(value, list):
        return [encoded(cell) for cell in value]
    if isinstance(value, dict):
        return {name: encoded(cell) for name, cell in value.items()}
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    raise ValueError(f"{type(value).__name__} needs a dedicated typed wire contract")


ARRAY_TYPES = {
    1000: (16, "boolean"),
    1005: (21, "int16"),
    1007: (23, "int32"),
    1016: (20, "int64"),
    1021: (700, "float32"),
    1022: (701, "float64"),
    1009: (25, "text"),
    2951: (2950, "uuid"),
    3807: (3802, "jsonb"),
}

ARRAY_ELEMENT_TYPES = {
    "boolean": "boolean",
    "int16": "smallint",
    "int32": "integer",
    "int64": "bigint",
    "float32": "real",
    "float64": "double precision",
    "text": "text",
    "uuid": "uuid",
    "jsonb": "jsonb",
}


def array_seed_text(prop, envelope):
    """Seed declared SQL arrays without losing bounds or SQL/JSON null identity.

    The parameter is explicitly cast by create_table; PostgreSQL performs its
    own element-domain validation. Never infer SQL arrays from ordinary lists.
    """
    if prop.get("type") != "sql_array":
        raise ValueError("SQL array seed requires a declared array column")
    pg_type(prop)  # Validate the declaration even for a whole-array SQL NULL.
    if envelope is None:
        return None
    if not isinstance(envelope, dict) or set(envelope) != {
        "dimensions",
        "values",
        "sql_nulls",
    }:
        raise ValueError("SQL array seed requires the ordinal envelope")
    dimensions, values, nulls = (
        envelope[key] for key in ("dimensions", "values", "sql_nulls")
    )
    if (
        not all(isinstance(part, list) for part in (dimensions, values, nulls))
        or len(dimensions) > 6
    ):
        raise ValueError("invalid bounded SQL array seed")
    count = 1 if dimensions else 0
    bounds = []
    for dimension in dimensions:
        if not isinstance(dimension, dict) or set(dimension) != {
            "length",
            "lower_bound",
        }:
            raise ValueError("invalid SQL array dimension")
        length, lower = dimension["length"], dimension["lower_bound"]
        if type(length) is not int or type(lower) is not int or length <= 0:
            raise ValueError("noncanonical SQL array dimension")
        upper = lower + length - 1
        if not -(2**31) <= lower <= upper < 2**31:
            raise ValueError("SQL array bound overflow")
        count *= length
        if count > 65536:
            raise ValueError("SQL array seed exceeds element budget")
        bounds.append(f"[{lower}:{upper}]")
    if (
        len(values) != count
        or len(nulls) != count
        or any(type(flag) is not bool for flag in nulls)
    ):
        raise ValueError("SQL array seed cardinality mismatch")
    element = prop["x-antfly-sql-type"]
    encoded_cells = []
    wire_bytes = sum(len(bound) for bound in bounds) + count * 2 + 1
    for value, is_null in zip(values, nulls, strict=True):
        if is_null:
            if value is not None:
                raise ValueError("SQL NULL seed element must have a null payload")
            encoded_cells.append("NULL")
            wire_bytes += 4
            continue
        if element == "jsonb":
            text = json.dumps(
                value, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            )
        elif element == "boolean":
            if type(value) is not bool:
                raise ValueError("invalid boolean array seed")
            text = "true" if value else "false"
        elif element.startswith("int"):
            if not isinstance(value, str) or not re.fullmatch(
                r"-?(0|[1-9][0-9]*)", value
            ):
                raise ValueError("integer array seeds require exact decimal strings")
            bits = int(element[3:])
            if not -(2 ** (bits - 1)) <= int(value) < 2 ** (bits - 1):
                raise ValueError("integer array seed out of range")
            text = value
        elif element.startswith("float"):
            if isinstance(value, str) and value in {"NaN", "Infinity", "-Infinity"}:
                text = value
            elif type(value) in {int, float} and math.isfinite(value):
                text = str(value)
            else:
                raise ValueError("invalid floating array seed")
        else:
            if not isinstance(value, str):
                raise ValueError("invalid string array seed")
            if element == "uuid" and str(UUID(value)) != value:
                raise ValueError("UUID array seeds must be canonical")
            text = value
        if "\x00" in text:
            raise ValueError("PostgreSQL text cannot contain NUL")
        size = len(text.encode()) + text.count("\\") + text.count('"') + 2
        wire_bytes += size
        if wire_bytes > 8 * 1024 * 1024:
            raise ValueError("SQL array seed exceeds wire budget")
        encoded_cells.append('"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"')
    offset = 0

    def nested(depth):
        nonlocal offset
        if depth == len(dimensions):
            value = encoded_cells[offset]
            offset += 1
            return value
        return (
            "{"
            + ",".join(nested(depth + 1) for _ in range(dimensions[depth]["length"]))
            + "}"
        )

    result = "".join(bounds) + "=" + nested(0) if dimensions else "{}"
    if len(result.encode()) > 8 * 1024 * 1024:
        raise ValueError("SQL array seed exceeds wire budget")
    return result


def array_reference(data, oid):
    """Independent PostgreSQL binary result decoder: no native codec or SQL rewrite.

    Keep SQL NULL flags separately from JSONB null, and preserve each axis's
    lower bound. Byte, element and rank bounds apply before constructing cells.
    """
    if oid not in ARRAY_TYPES or len(data) > 8 * 1024 * 1024:
        raise ValueError("array reference requires a supported bounded type")
    at = 0

    def take(size):
        nonlocal at
        if size < 0 or size > len(data) - at:
            raise ValueError("truncated PostgreSQL binary array")
        value = data[at : at + size]
        at += size
        return value

    def integer():
        return struct.unpack("!i", take(4))[0]

    rank, flags, element_oid = integer(), integer(), integer()
    element, kind = ARRAY_TYPES[oid]
    if rank < 0 or rank > 6 or flags not in (0, 1) or element_oid != element:
        raise ValueError("invalid PostgreSQL binary array header")
    dimensions, count = [], 1 if rank else 0
    for _ in range(rank):
        length, lower = integer(), integer()
        if length <= 0 or lower + length - 1 > 2147483647:
            raise ValueError("invalid PostgreSQL binary array dimension")
        count *= length
        if count > 65536:
            raise ValueError("array reference exceeds element budget")
        dimensions.append({"length": length, "lower_bound": lower})
    if count > (len(data) - at) // 4:
        raise ValueError("truncated PostgreSQL binary array cells")
    values, nulls = [], []
    widths = {
        "int16": (2, "!h"),
        "int32": (4, "!i"),
        "int64": (8, "!q"),
        "float32": (4, "!f"),
        "float64": (8, "!d"),
    }
    for _ in range(count):
        length = integer()
        if length == -1:
            values.append(None)
            nulls.append(True)
            continue
        payload = take(length)
        nulls.append(False)
        if kind in widths:
            width, code = widths[kind]
            if len(payload) != width:
                raise ValueError("invalid PostgreSQL binary array cell width")
            value = struct.unpack(code, payload)[0]
            if kind.startswith("int"):
                value = str(value)
            elif not math.isfinite(value):
                value = (
                    "NaN"
                    if math.isnan(value)
                    else "Infinity"
                    if value > 0
                    else "-Infinity"
                )
        elif kind == "boolean":
            if payload not in (b"\x00", b"\x01"):
                raise ValueError("invalid PostgreSQL binary boolean")
            value = payload == b"\x01"
        elif kind == "uuid":
            if len(payload) != 16:
                raise ValueError("invalid PostgreSQL binary UUID")
            value = str(UUID(bytes=payload))
        else:
            if kind == "jsonb":
                if not payload or payload[0] != 1:
                    raise ValueError("invalid PostgreSQL binary JSONB version")
                payload = payload[1:]
            text = payload.decode("utf-8")
            if "\x00" in text:
                raise ValueError("invalid PostgreSQL binary text")
            value = json.loads(text) if kind == "jsonb" else text
        values.append(value)
    if at != len(data) or (any(nulls) and flags == 0):
        raise ValueError("invalid PostgreSQL binary array framing")
    return {"dimensions": dimensions, "values": values, "sql_nulls": nulls}


def parameters(case, inferred_oids=None):
    from psycopg.types.json import Jsonb

    if inferred_oids is not None and len(inferred_oids) != len(case["params"]):
        raise ValueError("PostgreSQL parameter description cardinality mismatch")
    result = []
    for index, cell in enumerate(case["params"]):
        value = parameter(cell)
        if isinstance(cell, dict) and "json" in cell:
            value = json.loads(value) if isinstance(value, str) else value
            oid = inferred_oids[index] if inferred_oids is not None else None
            if oid == 1009:
                # The source tag is its API JSON transport, not a jsonb SQL
                # declaration. Only the independent server's parameter type
                # may identify this as text[], never SQL text heuristics or
                # the fact that its payload happens to be a JSON array.
                if value is not None and (
                    not isinstance(value, list)
                    or any(
                        item is not None and not isinstance(item, str) for item in value
                    )
                ):
                    raise ValueError(
                        "text[] parameter requires string or SQL NULL elements"
                    )
            elif oid in ARRAY_TYPES:
                raise ValueError(
                    "array parameter requires an explicit element-domain adapter"
                )
            else:
                value = Jsonb(value)
        result.append(value)
    return result


def describe_parameter_oids(connection, case):
    """Ask PostgreSQL to bind the unchanged statement before adapting API JSON.

    Parse/Describe of the unnamed statement executes no SQL and retains no
    named prepared resource. The subsequent raw cursor still executes the
    original statement and positional values, without inserted casts.
    """
    import psycopg

    prepared = connection.pgconn.prepare(
        b"", case["sql"].encode(connection.info.encoding)
    )
    if prepared.status != psycopg.pq.ExecStatus.COMMAND_OK:
        raise psycopg.errors.error_from_result(prepared, connection.info.encoding)
    described = connection.pgconn.describe_prepared(b"")
    if described.status != psycopg.pq.ExecStatus.COMMAND_OK:
        raise psycopg.errors.error_from_result(described, connection.info.encoding)
    return [described.param_type(index) for index in range(described.nparams)]


def execution_parameters(connection, case):
    inferred_oids = (
        describe_parameter_oids(connection, case)
        if any(isinstance(cell, dict) and "json" in cell for cell in case["params"])
        else None
    )
    return parameters(case, inferred_oids)


def create_table(db, name, props, rows, identity=False):
    from psycopg import sql
    from psycopg.types.json import Jsonb

    if (
        not props
        or len(props) > 128
        or any(not key.replace("_", "").isalnum() for key in props)
    ):
        raise ValueError("profile requires bounded ordinary column identifiers")
    columns = {"_id": {"type": "keyword"}, **props} if identity else props
    if identity and any(key.startswith("_") for key in props):
        raise ValueError("schema cannot replace reserved identity")
    definitions = [
        sql.SQL("{} {}{}").format(
            sql.Identifier(key),
            sql.SQL(pg_type(prop)),
            sql.SQL(" PRIMARY KEY" if identity and key == "_id" else ""),
        )
        for key, prop in columns.items()
    ]
    db.execute(
        sql.SQL("CREATE TABLE public.{} ({})").format(
            sql.Identifier(name), sql.SQL(",").join(definitions)
        )
    )
    insert = sql.SQL("INSERT INTO public.{} VALUES ({})").format(
        sql.Identifier(name),
        sql.SQL(",").join(
            sql.SQL("{}::{}").format(sql.Placeholder(), sql.SQL(pg_type(prop)))
            if prop.get("type") == "sql_array"
            else sql.Placeholder()
            for prop in columns.values()
        ),
    )
    # Physical seed order must not serve as an implicit SQL ORDER BY contract.
    for row in sorted(rows, key=lambda row: row["key"]):
        values = []
        for key, prop in columns.items():
            value = row["key"] if identity and key == "_id" else row["value"].get(key)
            if prop.get("type") == "sql_array":
                value = array_seed_text(prop, value)
            elif pg_type(prop) == "jsonb" and value is not None:
                value = Jsonb(value)
            values.append(value)
        db.execute(insert, values)


def empty_set_contract(db, case):
    """Explicit negative originals, with nonempty independent input witnesses.

    This is not a general empty-result waiver: both contradictory-status
    originals and the disjoint lower/upper projection have bounded probes.
    Every other read retains the existing nonempty requirement.
    """
    if case.get("id") in {"sql-0459", "sql-0516"}:
        probes = [
            "SELECT id FROM usage_records WHERE enabled IS TRUE",
            "SELECT id FROM usage_records WHERE lower(status) = 'open' OR lower(status) = 'pending'",
            "SELECT lower('active') AS normalized",
        ]
        observed = [
            execute(
                db,
                {"id": "negative-set-witness", "sql": query, "params": []},
                read=True,
            )
            for query in probes
        ]
        if observed[2]["rows"] != [["active"]]:
            raise ValueError("contradictory status witness changed")
        return "contradictory_status_intersection"
    if case.get("id") == "sql-0541":
        probes = [
            "SELECT lower(status) AS status_key FROM usage_records WHERE status = 'open'",
            "SELECT upper(status) AS status_key FROM usage_records WHERE enabled IS TRUE",
        ]
        observed = [
            execute(
                db,
                {"id": "negative-set-witness", "sql": query, "params": []},
                read=True,
            )
            for query in probes
        ]
        left, right = ({tuple(row) for row in result["rows"]} for result in observed)
        if left & right:
            raise ValueError("case-projection witnesses are not disjoint")
        return "disjoint_case_projection"
    return None


def execute(db, case, read=False, exact_numeric=False):
    import psycopg

    if re.search(
        r"\b(CURRENT_TIMESTAMP|CURRENT_DATE|CURRENT_TIME|random|randomblob)\b|\b(now|transaction_timestamp|statement_timestamp|clock_timestamp|timeofday)\s*\(",
        case["sql"],
        re.IGNORECASE,
    ):
        raise ValueError("nondeterministic/native clock profile required")
    # A client-side cursor buffers the entire PG result before fetchmany().
    # Use a server-side raw cursor for reads so the row bound is real, without
    # appending LIMIT or changing the source's positional SQL parameters.
    negative_contract = empty_set_contract(db, case) if read else None
    transaction = db.transaction(force_rollback=True) if read else nullcontext()
    with transaction:
        if read:
            db.execute("SET TRANSACTION READ ONLY")
        cursor = (
            psycopg.RawServerCursor(db, "antfly_reference")
            if read
            else psycopg.RawCursor(db)
        )
        with cursor:
            result = cursor_result(
                cursor,
                case,
                read,
                allow_empty=negative_contract is not None,
                exact_numeric=exact_numeric,
            )
            if negative_contract is not None:
                if result["rows"]:
                    raise ValueError("explicit empty set contract produced rows")
                result["empty_contract"] = negative_contract
            return result


def cursor_result(cursor, case, read, allow_empty=False, exact_numeric=False):
    cursor.execute(
        case["sql"], execution_parameters(cursor.connection, case), binary=True
    )
    # DECLARE ... FOR accepts SELECT, not arbitrary mutation statements.
    tag = "SELECT" if read else cursor.statusmessage.split()[0]
    if (read and tag != "SELECT") or (
        not read and tag not in {"INSERT", "UPDATE", "DELETE"}
    ):
        raise ValueError("statement does not match the campaign execution contract")
    rows = cursor.fetchmany(ROW_LIMIT + 1) if cursor.description else []
    if len(rows) > ROW_LIMIT:
        raise ValueError("reference exceeds row budget")
    if not rows and read and case["id"] not in EMPTY_CONTRACTS and not allow_empty:
        raise ValueError("empty result does not exercise this shape")
    if not read and cursor.rowcount <= 0:
        raise ValueError("non-exercising mutation")
    for row in rows:
        for column, cell in zip(cursor.description, row, strict=True):
            if isinstance(cell, list) and column.type_code not in {
                *ARRAY_TYPES,
                114,
                3802,
            }:
                raise ValueError(
                    "array reference requires an explicit supported element type"
                )
    return {
        "id": case["id"],
        "columns": [column.name for column in cursor.description]
        if cursor.description
        else [],
        "rows": [
            [
                array_reference(
                    cursor.pgresult.get_value(i, j), cursor.description[j].type_code
                )
                if cursor.description[j].type_code in ARRAY_TYPES
                and cursor.pgresult.get_value(i, j) is not None
                else str(cell)
                if exact_numeric
                and cursor.description[j].type_code == 1700
                and cell is not None
                else encoded(cell)
                for j, cell in enumerate(row)
            ]
            for i, row in enumerate(rows)
        ],
        # JSON null and SQL NULL decode to Python None; preserve the wire
        # provenance from libpq rather than guessing from decoded values.
        "sql_nulls": [
            [cursor.pgresult.get_value(i, j) is None for j in range(len(row))]
            for i, row in enumerate(rows)
        ],
        "column_oids": [column.type_code for column in cursor.description]
        if cursor.description
        else [],
        "affected": 0 if read else cursor.rowcount,
    }


INDEX_OWNER_PROFILES = {
    "partial-active-email": (
        "usage_records_active_email_key",
        "CREATE UNIQUE INDEX usage_records_active_email_key ON usage_records (email) WHERE status = 'active'",
    ),
    "lower-email": (
        "usage_records_lower_email_key",
        "CREATE UNIQUE INDEX usage_records_lower_email_key ON usage_records (lower(email))",
    ),
    "tenant-lower-email": (
        "usage_records_tenant_lower_email_key",
        "CREATE UNIQUE INDEX usage_records_tenant_lower_email_key ON usage_records (tenant_id, lower(email))",
    ),
    "upper-email": (
        "usage_records_upper_email_key",
        "CREATE UNIQUE INDEX usage_records_upper_email_key ON usage_records (upper(email))",
    ),
}


def mutation_profile(constraint_profile="base"):
    """Explicit owner preconditions, never inferred from a successful query."""
    profile = json.loads((FIXTURES / "sql_mutation_campaign_profile.json").read_text())
    if constraint_profile == "base":
        return profile
    if constraint_profile in INDEX_OWNER_PROFILES:
        name, ddl = INDEX_OWNER_PROFILES[constraint_profile]
        profile["description"] = (
            "Explicit native index-owner activation with unchanged original "
            "SQL, parameters and seed rows; complete three-table postimages."
        )
        profile["index_owner_profile"] = constraint_profile
        profile["index_owner_ddl"] = ddl
        profile["admission_probes"] = [
            {
                "sql": "INSERT INTO usage_records(id,tenant_id,email,status) VALUES ('index_probe','t1','a@example.test','active')",
                "sqlstate": "23505",
            },
            {
                "sql": f"INSERT INTO usage_records(id) VALUES ('index_probe') ON CONFLICT ON CONSTRAINT {name} DO NOTHING",
                "sqlstate": "42704",
            },
            {
                "sql": "INSERT INTO usage_records(id,email) VALUES ('index_probe','a@example.test') ON CONFLICT(email) DO NOTHING",
                "sqlstate": "42P10",
            },
        ]
        return profile
    if constraint_profile != "unique-email":
        raise ValueError("unknown mutation constraint profile")
    profile["description"] = (
        "Native-activated logical primary keys plus UNIQUE(email). "
        "Unchanged original SQL, parameters and seed rows; complete RETURNING "
        "and postimages of every table. Admission probes must independently "
        "reject non-arbiter uniqueness collisions before any case is credited."
    )
    profile["unique"] = [["email"]]
    # This source cohort inserts the proposed status into a distinct nullable
    # column; do not rewrite those statements to fit the smaller base schema.
    properties(profile["schema"])["next_status"] = {"type": "keyword"}
    profile["admission_probes"] = [
        {
            "sql": "INSERT INTO usage_records (id,email) VALUES ('unique_probe','a@example.test')",
            "sqlstate": "23505",
        }
    ]
    return profile


# Explicit zero-effect contracts, not a blanket exemption for empty fixtures.
# Hashes bind the unchanged source statement; independent observers prove the
# conflicting source population before the original mutation executes.
MUTATION_NOOP_OBSERVERS = {
    "sql-1432": (
        "534b804c6a4a346076d39299fa092a7ea3df42318782e07c140cf163dab5fa15",
        "SELECT count(*) FROM public.usage_records WHERE status = 'ready'",
    ),
    "sql-1462": (
        "c482ec8edadb210d392d7db106be8ef2761fe87888781c6a586d8d33828d9854",
        "SELECT count(*) FROM public.usage_records WHERE id = 'u1'",
    ),
}


def mutation_noop_contract(db, case, profile, row_limit):
    observer = MUTATION_NOOP_OBSERVERS.get(case["id"])
    if observer is None:
        return None
    digest, query = observer
    if (
        hashlib.sha256(case["sql"].encode("utf-8")).hexdigest() != digest
        or case["params"]
        or profile.get("primary_key") != ["id"]
    ):
        raise ValueError(
            "zero-effect mutation requires its exact source and primary owner"
        )
    eligible = db.execute(query).fetchone()[0]
    if not 0 < eligible <= row_limit:
        raise ValueError(
            "zero-effect mutation has no bounded conflicting source population"
        )
    return {"kind": "primary_conflict_do_nothing", "eligible_rows": eligible}


def mutation_reference(
    db,
    cases,
    profile,
    row_limit=ROW_LIMIT,
    byte_limit=16 * 1024 * 1024,
    *,
    negative_sqlstates=None,
):
    """Exact mutations, isolated by savepoints, with complete multi-table state.

    Psycopg 3.3.6 streaming discards the terminal command result. The pinned
    adapter below retains its authentic command tag/count instead of inferring
    affected rows from RETURNING or buffering the complete libpq result.
    This is an oracle-only adapter, not production execution machinery.
    """
    import psycopg
    from contextlib import closing
    from psycopg import sql
    from psycopg.generators import fetch
    from psycopg.pq import ExecStatus

    negative_sqlstates = negative_sqlstates or {}
    if set(negative_sqlstates) - {case["id"] for case in cases} or any(
        not isinstance(code, str) or not re.fullmatch(r"[0-9A-Z]{5}", code)
        for code in negative_sqlstates.values()
    ):
        raise ValueError("invalid explicit mutation rejection contracts")

    if psycopg.__version__ != "3.3.6":
        raise RuntimeError("mutation streaming oracle requires pinned psycopg 3.3.6")
    if not 0 < row_limit <= ROW_LIMIT:
        raise ValueError("invalid mutation reference row limit")
    if not 0 < byte_limit <= 64 * 1024 * 1024:
        raise ValueError("invalid mutation reference byte limit")
    # These are declared fixture preconditions, not a user-supplied SQL hook.
    # Keep the exact canonical DDL in the output for native compiler activation,
    # and fail closed on missing, altered, or undeclared owner definitions.
    owner_profile = profile.get("index_owner_profile")
    owner_ddl = profile.get("index_owner_ddl")
    if owner_profile is not None or owner_ddl is not None:
        if (
            not isinstance(owner_profile, str)
            or owner_profile not in INDEX_OWNER_PROFILES
            or owner_ddl != INDEX_OWNER_PROFILES[owner_profile][1]
            or profile.get("unique")
        ):
            raise ValueError("invalid declared index owner profile")

    class StreamingMutationCursor(psycopg.RawCursor):
        terminal = None

        def _stream_fetchone_gen(self, first):
            result = yield from fetch(self._pgconn)
            if result is None:
                return None
            if result.status in {ExecStatus.SINGLE_TUPLE, ExecStatus.TUPLES_CHUNK}:
                self.pgresult = result
                self._tx.set_pgresult(result, set_loaders=first)
                if first:
                    self._make_row = self._make_row_maker()
                return result
            if result.status in {ExecStatus.TUPLES_OK, ExecStatus.COMMAND_OK}:
                self.terminal = result
                while (yield from fetch(self._pgconn)) is not None:
                    raise ValueError("multiple SQL results are not a mutation contract")
                return None
            return self._raise_for_result(result)

    def collect(cursor, query, params, budget, label):
        rows, nulls = [], []
        # Single-row libpq mode bounds outstanding rows; byte admission bounds
        # retained decoded output across RETURNING and every post-state table.
        # Closing a partially consumed generator cancels/drains before rollback.
        with closing(cursor.stream(query, params)) as stream:
            for row in stream:
                if len(rows) >= row_limit:
                    raise ValueError(label + " exceeds row budget")
                raw = [cursor.pgresult.get_value(0, i) for i in range(len(row))]
                size = sum(len(cell) for cell in raw if cell is not None)
                if size > budget[0]:
                    raise ValueError(label + " exceeds byte budget")
                budget[0] -= size
                rows.append([encoded(cell) for cell in row])
                nulls.append([cell is None for cell in raw])
        terminal = cursor.terminal
        if terminal is None or not terminal.command_status:
            raise ValueError("missing command completion")
        return {
            "command_tag": terminal.command_status.decode("ascii").split()[0],
            "affected": terminal.command_tuples,
            "columns": [
                terminal.fname(i).decode("utf-8") for i in range(terminal.nfields)
            ],
            "column_oids": [terminal.ftype(i) for i in range(terminal.nfields)],
            "rows": rows,
            "sql_nulls": nulls,
        }

    def capture_tables(tables, budget, label="mutation final state"):
        states = {}
        for table in tables:
            columns = list(properties(table["schema"]))
            query = sql.SQL("SELECT {} FROM public.{} ORDER BY {}").format(
                sql.SQL(",").join(map(sql.Identifier, columns)),
                sql.Identifier(table["name"]),
                sql.SQL(",").join(map(sql.Identifier, columns)),
            )
            with StreamingMutationCursor(db) as cursor:
                state = collect(cursor, query, None, budget, label)
            if state.pop("command_tag") != "SELECT":
                raise ValueError("invalid table state command")
            state.pop("affected")
            states[table["name"]] = state
        return states

    tables = [
        {
            "name": "usage_records",
            "schema": profile["schema"],
            "rows": profile["rows"],
            "primary_key": profile.get("primary_key", []),
            "unique": profile.get("unique", []),
            "checks": profile.get("checks", []),
            "foreign_keys": profile.get("foreign_keys", []),
            "indexes": profile.get("indexes", []),
        },
        *profile.get("additional_tables", []),
    ]
    names = [table["name"] for table in tables]
    if len(tables) > 8 or len(set(names)) != len(names):
        raise ValueError("mutation profile requires distinct bounded table names")
    if sum(len(table["rows"]) for table in tables) > row_limit:
        raise ValueError("mutation seed rows exceed the profile budget")
    entries, excluded = [], []
    with db.transaction(force_rollback=True):
        for table in tables:
            props = properties(table["schema"])
            if any(
                prop.get("type") in {"array", "sql_array"} for prop in props.values()
            ):
                raise ValueError("typed SQL arrays require a dedicated column profile")
            if any(table.get(field) for field in ("checks", "foreign_keys", "indexes")):
                raise ValueError("constraint/index owner profile is not declared")
            if len(table.get("unique", [])) > 128 or any(
                not key for key in table.get("unique", [])
            ):
                raise ValueError("unique constraints require bounded nonempty keys")
            # Identity/default producers need per-case sequence/state reset;
            # savepoint rollback alone is not an oracle for those contracts.
            if any("generated" in prop or "default" in prop for prop in props.values()):
                raise ValueError(
                    "generated/default owner profile requires explicit reset"
                )
            create_table(db, table["name"], props, table["rows"])
            keys = [("PRIMARY KEY", table.get("primary_key", []))]
            keys += [("UNIQUE", key) for key in table.get("unique", [])]
            for kind, columns in keys:
                if not columns:
                    continue
                if len(set(columns)) != len(columns) or set(columns) - set(props):
                    raise ValueError(
                        "constraint columns must belong to the pinned schema"
                    )
                db.execute(
                    sql.SQL("ALTER TABLE public.{} ADD {} ({})").format(
                        sql.Identifier(table["name"]),
                        sql.SQL(kind),
                        sql.SQL(",").join(map(sql.Identifier, columns)),
                    )
                )
        if owner_ddl is not None:
            db.execute(owner_ddl)
        probes = profile.get("admission_probes", [])
        if len(probes) > 128:
            raise ValueError("mutation admission probes exceed the profile budget")
        for probe in probes:
            if (
                not isinstance(probe.get("sql"), str)
                or not 0 < len(probe["sql"]) <= byte_limit
            ):
                raise ValueError("invalid mutation admission probe")
            expected = probe.get("sqlstate")
            if not isinstance(expected, str) or not re.fullmatch(
                r"[0-9A-Z]{5}", expected
            ):
                raise ValueError("invalid admission SQLSTATE")
            try:
                with db.transaction(force_rollback=True):
                    # An incorrectly accepted probe must not bypass the same
                    # streaming row/byte bounds as the mutation campaign.
                    with StreamingMutationCursor(db) as cursor:
                        collect(
                            cursor, probe["sql"], None, [byte_limit], "admission probe"
                        )
            except psycopg.Error as error:
                if error.sqlstate != expected:
                    raise ValueError(
                        "mutation admission probe SQLSTATE drift"
                    ) from error
            else:
                raise ValueError("mutation admission probe unexpectedly succeeded")
        for case in cases:
            try:
                if case["id"] not in negative_sqlstates and re.search(
                    r"\b(CURRENT_TIMESTAMP|CURRENT_DATE|CURRENT_TIME|random|randomblob|gen_random_uuid)\b",
                    case["sql"],
                    re.I,
                ):
                    raise ValueError(
                        "nondeterministic/native producer profile required"
                    )
                with db.transaction(force_rollback=True):
                    remaining = [byte_limit]
                    noop = mutation_noop_contract(db, case, profile, row_limit)
                    before = (
                        capture_tables(tables, remaining, "mutation initial state")
                        if noop is not None
                        else None
                    )
                    with StreamingMutationCursor(db) as cursor:
                        entry = collect(
                            cursor,
                            case["sql"],
                            execution_parameters(db, case),
                            remaining,
                            "mutation RETURNING",
                        )
                    tag = entry["command_tag"]
                    affected = entry["affected"]
                    if tag not in {"INSERT", "UPDATE", "DELETE", "MERGE"}:
                        raise ValueError("statement is not a mutation")
                    if affected is None or not 0 <= affected <= row_limit:
                        raise ValueError(
                            "mutation is non-exercising or exceeds row budget"
                        )
                    if noop is None and affected == 0:
                        raise ValueError(
                            "mutation is non-exercising without a zero-effect contract"
                        )
                    entry.update(
                        id=case["id"], final_tables=capture_tables(tables, remaining)
                    )
                    if noop is not None:
                        if (
                            tag != "INSERT"
                            or affected != 0
                            or entry["rows"]
                            or entry["final_tables"] != before
                        ):
                            raise ValueError(
                                "zero-effect mutation changed its result or table state"
                            )
                        entry["noop_contract"] = noop
                    if case["id"] in negative_sqlstates:
                        raise ValueError(
                            "declared mutation rejection unexpectedly succeeded"
                        )
                    entries.append(entry)
            except (psycopg.Error, ValueError, KeyError, TypeError) as error:
                if (
                    case["id"] in negative_sqlstates
                    and isinstance(error, psycopg.Error)
                    and error.sqlstate == negative_sqlstates[case["id"]]
                ):
                    entries.append(
                        {
                            "id": case["id"],
                            "sqlstate": error.sqlstate,
                            "command_tag": "",
                            "affected": 0,
                            "columns": [],
                            "column_oids": [],
                            "rows": [],
                            "sql_nulls": [],
                            "final_tables": capture_tables(
                                tables, [byte_limit], "rejected mutation final state"
                            ),
                        }
                    )
                    continue
                excluded.append(
                    {
                        "id": case["id"],
                        "sqlstate": getattr(error, "sqlstate", None),
                        "reason": str(error),
                    }
                )
    return {
        "format": 3,
        "reference": "PostgreSQL exact SQL",
        "profile": profile,
        "entries": entries,
        "excluded": excluded,
    }


def aggregate_order_observer(case):
    """Expose complete COUNT peer frontiers without imposing a tie order.

    The source query still executes exactly as stored in the inventory. Only
    this independent observer drops LIMIT and projects the existing sort key.
    Fail closed outside the explicit simple grouped-count shape.
    """
    if case.get("family") != "aggregate":
        return None
    match = re.fullmatch(
        r"SELECT organization_id, (COUNT\(\*\)(?: FILTER \(WHERE .+\))?) "
        r"AS ([a-z_]+) FROM usage_records(.*?) GROUP BY organization_id "
        r"ORDER BY \2 DESC LIMIT 5",
        case["sql"],
    )
    if not match:
        return None
    expression, label, predicate = match.groups()
    return (
        f"SELECT organization_id, {expression} AS {label}, "
        f"{expression} AS order_key FROM usage_records{predicate} "
        "GROUP BY organization_id ORDER BY order_key DESC"
    )


def join_order_observer(case, retain_offset=True):
    """Expose original join peers without inventing a deterministic tie order.

    The original executes unchanged. Only the independent witness drops LIMIT
    and exposes its existing key. OFFSET is retained after separately proving
    that its cut does not split a peer group.
    """
    if case.get("family") != "join" and case.get("id") != "sql-1216":
        raise ValueError("join witness requires an original join")
    match = re.fullmatch(
        r"(.+) ORDER BY (order_id|1|3) (ASC|DESC|USING >)( NULLS FIRST)? LIMIT ([0-9]+)(?: OFFSET ([0-9]+))?",
        case["sql"],
    )
    if not match:
        raise ValueError("original join witness shape changed")
    body, key, direction, nulls, _, offset = match.groups()
    if not body.startswith(("SELECT ", "WITH ")):
        raise ValueError("original join witness source changed")
    expression = "join_witness.amount" if key == "3" else "join_witness.order_id"
    suffix = f" OFFSET {offset}" if retain_offset and offset else ""
    # A wrapper preserves the body, including CTEs and IS DISTINCT FROM. Never
    # splice at a textual FROM that could belong to a predicate or subquery.
    return f"SELECT join_witness.*, {expression} AS order_key FROM ({body}) AS join_witness ORDER BY {expression} {direction}{nulls or ''}{suffix}"


def read_reference(db, cases, profile, *, order_observers=None):
    import psycopg

    entries, excluded = [], []
    with db.transaction(force_rollback=True):
        create_table(
            db, "usage_records", properties(profile["schema"]), profile["rows"]
        )
        for table in profile.get("additional_tables", []):
            create_table(db, table["name"], properties(table["schema"]), table["rows"])
        for case in cases:
            try:
                with db.transaction(force_rollback=True):
                    db.execute("SET TRANSACTION READ ONLY")
                    entry = execute(
                        db,
                        case,
                        read=True,
                        exact_numeric=profile.get("exact_numeric", False),
                    )
                    observer_sql = (
                        (order_observers or {}).get(case["id"])
                        or ORDER_OBSERVERS.get(case["id"])
                        or aggregate_order_observer(case)
                    )
                    if profile.get("original_join_witnesses"):
                        observer_sql = join_order_observer(case)
                        offset = re.search(r" OFFSET ([0-9]+)$", case["sql"])
                        if offset:
                            full = execute(
                                db,
                                {**case, "sql": join_order_observer(case, False)},
                                read=True,
                                exact_numeric=profile.get("exact_numeric", False),
                            )
                            cut = int(offset.group(1))
                            if (
                                cut <= 0
                                or cut >= len(full["rows"])
                                or full["rows"][cut - 1][-1] == full["rows"][cut][-1]
                            ):
                                raise ValueError(
                                    "join OFFSET witness splits a peer group or has no following row"
                                )
                    if "sql-1345" <= case["id"] <= "sql-1365":
                        # These originals sort by their projected amount. The
                        # observer exposes the full peer frontier, not a second
                        # arbitrary LIMIT selection. Source execution above is
                        # unchanged; OFFSET cases have unique fixture keys.
                        if case["id"] in {"sql-1358", "sql-1359", "sql-1365"}:
                            observer_sql, count = re.subn(r" LIMIT 5$", "", case["sql"])
                            if count != 1:
                                raise ValueError("lateral observer shape changed")
                            observer_sql = observer_sql.replace(
                                "latest.amount AS latest_amount FROM",
                                "latest.amount AS latest_amount, latest.amount AS order_key FROM",
                                1,
                            )
                    if observer_sql:
                        observer = execute(
                            db,
                            {**case, "sql": observer_sql},
                            read=True,
                            exact_numeric=profile.get("exact_numeric", False),
                        )
                        groups = []
                        key = object()
                        for row, nulls in zip(
                            observer["rows"], observer["sql_nulls"], strict=True
                        ):
                            if row[-1] != key:
                                key = row[-1]
                                groups.append({"rows": [], "sql_nulls": []})
                            groups[-1]["rows"].append(row[:-1])
                            groups[-1]["sql_nulls"].append(nulls[:-1])
                        entry["ordered_groups"] = groups
                        validate_ordered_groups(entry)
                    entries.append(entry)
            except (psycopg.Error, ValueError, KeyError, TypeError) as error:
                excluded.append({"id": case["id"], "reason": str(error)})
    return {
        "format": 2,
        "reference": "PostgreSQL exact SQL",
        "profile": profile,
        "entries": entries,
        "excluded": excluded,
        **(
            {"exact_builtin_types": True} if profile.get("exact_numeric", False) else {}
        ),
    }


def numeric_window_profile():
    """Unique ordered frontiers and exact NUMERIC outputs, not float oracles."""
    profile = json.loads((FIXTURES / "sql_read_campaign_profile.json").read_text())
    profile["exact_numeric"] = True
    properties(profile["schema"])["amount"] = {
        "type": "integer",
        "x-antfly-sql-type": "int32",
    }
    template = deepcopy(profile["rows"][0]["value"])
    profile["rows"] = []
    for i in range(24):
        value = deepcopy(template)
        value.update(
            id=f"window-{i:02}",
            status="open",
            tenant_id="window-tenant",
            organization_id="window-org",
            amount=3 * i + (1 if i % 2 else 2),
            quantity=3,
        )
        profile["rows"].append({"key": value["id"], "value": value})
    return profile


def text_read_profile():
    """Nonempty text witnesses; preserve the original SQL and parameters."""
    profile = json.loads((FIXTURES / "sql_read_campaign_profile.json").read_text())
    props = properties(profile["schema"])
    props["status"]["nullable"] = True
    props["email"]["nullable"] = True
    # PostgreSQL chr accepts int4, not the storage-default int8.
    props["amount"] = {"type": "integer", "x-antfly-sql-type": "int32"}
    template = deepcopy(profile["rows"][0]["value"])
    profile["rows"] = []
    for i, status in enumerate(
        [
            "op_A",
            "op%active",
            "ACTIVE12",
            "ACTIVE2",
            "atest",
            "étest",
            "open",
            "open",
            "",
            None,
            "active",
            "ready",
        ]
    ):
        value = deepcopy(template)
        value.update(
            id=f"text-{i:02}",
            status=status,
            amount=[65, 66, 233, 128512, 67, 68, 69, 70, 0, 0, 71, 72][i],
            quantity=i + 1,
            organization_id=f"org-{i % 3}",
            tenant_id="text-tenant",
            created_at=f"2025-01-{i + 1:02}T00:00:00Z",
            email=[
                "ADA@EXAMPLE.TEST",
                "grace@example.test",
                "other@example.test",
                None,
            ][i % 4],
        )
        value["metadata"]["source"] = "manual" if i % 2 else "autoscale_delta"
        profile["rows"].append({"key": value["id"], "value": value})
    return profile


def join_read_profile():
    """Typed join witnesses with real duplicate rows, NULLs and missing peers."""
    profile = json.loads((FIXTURES / "sql_read_campaign_profile.json").read_text())
    props = properties(profile["schema"])
    props["scope"] = {"type": "keyword", "nullable": True}
    props["amount"]["nullable"] = True
    props["enabled"]["nullable"] = True
    profile["original_join_witnesses"] = True
    for row in profile["rows"]:
        value = row["value"]
        value["scope"] = "read write"
        if value["kind"] == "order":
            value["metadata"]["source"] = "orders"
        elif value["id"] == "c1":
            value["name"] = "Ada"
            value.pop("enabled")
            value["metadata"]["source"] = "external"
        else:
            value["name"] = "ad_user"
            value["scope"] = "write"

    def row(key, identity, customer, name, *, kind="order", tenant="t3", amount=-2):
        value = deepcopy(profile["rows"][0]["value"])
        value.update(
            id=identity,
            customer_id=customer,
            name=name,
            kind=kind,
            tenant_id=tenant,
            amount=amount,
            enabled=True,
        )
        value["metadata"] = {
            "source": "orders" if kind == "order" else "external",
            "flags": [],
        }
        return {"key": key, "value": value}

    duplicate = row("duplicate-order-a", "00-dup", "dup", "Duplicate order")
    duplicate_copy = deepcopy(duplicate)
    duplicate_copy["key"] = "duplicate-order-b"
    null_key = row("null-key", "00-null-key", "unused", "Null key", tenant="t1")
    null_key["value"].pop("customer_id")
    null_amount = row("null-amount", "99-null-amount", "c1", "Null amount", tenant="t1")
    null_amount["value"].pop("amount")
    profile["rows"].extend(
        [
            row("bot", "bot", "bot", "bot_automaton", kind="customer"),
            row("duplicate-customer-a", "dup", "dup", "Dupe A", kind="customer"),
            row("duplicate-customer-b", "dup", "dup", "Dupe B", kind="customer"),
            row("shadow", "c1", "c1", "Shadow", kind="customer", tenant="other"),
            duplicate,
            duplicate_copy,
            row("missing", "00-missing", "missing", "Missing customer", tenant="t1"),
            null_key,
            null_amount,
        ]
    )
    customers = [
        deepcopy(row) for row in profile["rows"] if row["value"]["kind"] == "customer"
    ]
    customers.append(
        row("orphan", "orphan", "orphan", "Orphan", kind="customer", tenant="t1")
    )
    profile["additional_tables"] = [
        {
            "name": "customer_records",
            "schema": deepcopy(profile["schema"]),
            "rows": customers,
        }
    ]
    return profile


def set_read_profile():
    """Independent physical rows with duplicate logical values and three tables.

    Logical id is deliberately not a primary key: SQL set multiplicities are
    distinct from physical document identity. Keep the baseline read fixture
    unchanged; this campaign supplies nonempty intersection and OFFSET witnesses.
    """
    profile = json.loads((FIXTURES / "sql_read_campaign_profile.json").read_text())
    for column in ("id", "status"):
        properties(profile["schema"])[column]["nullable"] = True
    seed = profile["rows"][0]["value"]

    def row(key, identity, status, enabled=True, tenant="t1"):
        value = deepcopy(seed)
        value.update(id=identity, status=status, enabled=enabled, tenant_id=tenant)
        return {"key": key, "value": value}

    profile["rows"] = [
        row("open-a", "a", "open"),
        row("open-a-copy", "a", "open"),
        row("closed-a", "a", "closed"),
        row("open-b", "b", "open"),
        row("open-c", "c", "open", False),
        row("closed-d", "d", "closed"),
        row("null-id", None, "open"),
        row("null-status", "e", None),
    ]
    profile["additional_tables"] = [
        {
            "name": "archived_records",
            "schema": deepcopy(profile["schema"]),
            "rows": [
                row("deleted-a", "a", "deleted"),
                row("deleted-a-copy", "a", "deleted"),
                row("deleted-d", "d", "deleted", False, "t2"),
                row("archived-z", "z", "archived"),
                row("deleted-null", None, "deleted"),
            ],
        },
        {
            "name": "tenant_records",
            "schema": deepcopy(profile["schema"]),
            "rows": [
                row("tenant-t1", "t1", "active"),
                row("tenant-t2", "t2", "inactive", tenant="t2"),
            ],
        },
    ]
    return profile


def aggregate_read_profile():
    """Independent aggregate witnesses: matches, nonmatches and SQL NULLs.

    Keep the baseline campaign unchanged. In particular, the regex inputs must
    include distinct uppercase captures, repeated captures, multiple digit
    groups, Unicode text, no match, empty text and a SQL NULL.
    """
    columns = {
        "organization_id": {"type": "keyword"},
        "status": {"type": "keyword", "nullable": True},
        "quantity": {"type": "integer", "nullable": True},
        "enabled": {"type": "boolean", "nullable": True},
        "metadata": {"type": "json", "nullable": True},
    }
    values = [
        ("a", "op_READY12 34", 3, True, "external"),
        ("a", "active", 2, False, "internal"),
        ("a", "OPEN", 0, None, "external"),
        ("a", "X9 Y10", None, True, None),
        ("b", "open", 1, False, "internal"),
        ("b", "READY12", 4, None, "external"),
        ("b", "éZ7", 0, True, None),
        ("c", "", 0, False, "external"),
        ("c", None, None, None, None),
    ]
    return {
        "format": 1,
        "schema": {
            "version": 1,
            "storage_mode": "relational",
            "default_type": "row",
            "document_schemas": {
                "row": {
                    "schema": {
                        "type": "object",
                        "properties": columns,
                        "additionalProperties": False,
                    }
                }
            },
        },
        "rows": [
            {
                "key": f"r{index:02}",
                "value": {
                    "organization_id": organization,
                    **({"status": status} if status is not None else {}),
                    **({"quantity": quantity} if quantity is not None else {}),
                    **({"enabled": enabled} if enabled is not None else {}),
                    "metadata": {"source": source},
                },
            }
            for index, (organization, status, quantity, enabled, source) in enumerate(
                values
            )
        ],
    }


def typed_array_read_profile():
    """Keep the scalar campaign stable; declare a separate stored-array domain."""
    profile = json.loads((FIXTURES / "sql_read_campaign_profile.json").read_text())
    properties(profile["schema"])["tags"] = {
        "type": "sql_array",
        "x-antfly-sql-type": "text",
        "nullable": True,
    }
    for row in profile["rows"]:
        if row["value"].get("quantity") == 0:
            row["value"]["quantity"] = 1
        values = row["value"].get("tags")
        row["value"]["tags"] = (
            None
            if values is None
            else {
                "dimensions": [{"length": len(values), "lower_bound": 1}]
                if values
                else [],
                "values": values,
                "sql_nulls": [value is None for value in values],
            }
        )
    # Exercise SQL NULL, empty arrays, nullable cells and non-default bounds.
    # No statement or source-owned parameter is changed for this profile.
    profile["rows"][2]["value"]["tags"] = None
    profile["rows"][1]["value"]["tags"] = {
        "dimensions": [{"length": 4, "lower_bound": 1}],
        "values": ["cold", "old", "extra", "last"],
        "sql_nulls": [False] * 4,
    }
    profile["rows"][3]["value"]["tags"]["dimensions"][0]["lower_bound"] = -1
    profile["rows"][7]["value"]["tags"]["dimensions"][0]["lower_bound"] = 0
    return profile


def validate_ordered_groups(entry):
    """Check a complete ordered prefix, permitting only genuine peer ties."""
    offset = 0
    for group in entry["ordered_groups"]:
        count = min(len(group["rows"]), len(entry["rows"]) - offset)
        candidates = list(zip(group["rows"], group["sql_nulls"], strict=True))
        for row, nulls in zip(
            entry["rows"][offset : offset + count],
            entry["sql_nulls"][offset : offset + count],
            strict=True,
        ):
            candidate = (row, nulls)
            if candidate not in candidates:
                raise ValueError("result is not an eligible ordered peer prefix")
            candidates.remove(candidate)
        offset += count
        if offset == len(entry["rows"]):
            return
    raise ValueError("ordered reference frontier is incomplete")


def normalize_ordered_contract(entry):
    """Canonicalize only members of genuine peers, never the frontier order."""
    if "ordered_groups" not in entry:
        return
    validate_ordered_groups(entry)
    for group in entry["ordered_groups"]:
        pairs = sorted(
            zip(group["rows"], group["sql_nulls"], strict=True),
            key=lambda pair: json.dumps(pair, sort_keys=True, allow_nan=False),
        )
        group["rows"] = [row for row, _ in pairs]
        group["sql_nulls"] = [nulls for _, nulls in pairs]
    entry["row_count"] = len(entry.pop("rows"))
    entry.pop("sql_nulls")


DOCUMENT_SLUG_IDS = {f"sql-{n:04}" for n in range(960, 967)}
DOCUMENT_ARRAY_IDS = {
    "sql-1007",
    *[f"sql-{n:04}" for n in range(1018, 1023)],
    "sql-1025",
}
DOCUMENT_POSITION_IDS = {f"sql-{n:04}" for n in range(1047, 1054)}


def document_witness_rows(identity):
    """Explicit matching rows; never rewrite original SQL or grant index proof."""
    rows = deepcopy(SEEDS)
    first = rows[0]["value"]
    if identity in DOCUMENT_SLUG_IDS:
        first["status"] = "Draft Launch"
    elif identity in DOCUMENT_ARRAY_IDS:
        first["metadata"]["flags"] = ["rated", "hot"]
    elif identity in DOCUMENT_POSITION_IDS:
        first["status"] = "warm"
    elif identity == "sql-0918":
        # This original declares a closed metadata object containing only plan.
        # Seed rows must satisfy that contract before testing the unchanged
        # INSERT's undefined flattened metadata_plan column.
        for ordinal, row in enumerate(rows):
            row["value"]["metadata"] = {"plan": "basic" if ordinal == 0 else "pro"}
    elif identity == "sql-1091":
        # Absent optional property is SQL NULL; explicit JSON null is a
        # different document validation and projection contract.
        del first["status"]
    return rows


def document_schema_seed_rows(rows, schema):
    """Fit witness data to closed source objects without changing declarations."""
    root = schema["document_schemas"][schema.get("default_type", "doc")]["schema"]

    def project(value, declaration):
        if not isinstance(value, dict) or not isinstance(declaration, dict):
            return
        props = declaration.get("properties", {})
        patterns = declaration.get("patternProperties", {})
        for name in list(value):
            if name in props:
                project(value[name], props[name])
                continue
            matched = [
                rule for pattern, rule in patterns.items() if re.search(pattern, name)
            ]
            if matched:
                for rule in matched:
                    project(value[name], rule)
            elif declaration.get("additionalProperties") is False:
                del value[name]
            elif isinstance(declaration.get("additionalProperties"), dict):
                project(value[name], declaration["additionalProperties"])

    result = deepcopy(rows)
    for row in result:
        project(row["value"], root)
    return result


DOCUMENT_NEGATIVE_IDS = {
    "sql-0970",
    "sql-0971",
    "sql-0972",
    "sql-0973",
    "sql-0891",
    "sql-0911",
    "sql-0913",
    "sql-0918",
    "sql-0922",
    "sql-0928",
    "sql-0929",
    "sql-0930",
    "sql-0932",
    "sql-0933",
    "sql-0934",
    "sql-0938",
    "sql-0946",
    "sql-1069",
    "sql-1075",
}


def document_reference(db, cases, schemas, *, annotation_only=False):
    import psycopg
    from psycopg import sql

    entries, excluded = [], []
    for case in cases:
        schema = schemas[case["id"]]
        seeds = (
            document_schema_seed_rows(document_witness_rows(case["id"]), schema)
            if annotation_only
            else SEEDS
        )
        raw = json.dumps(schema)
        generated_names = {
            name for name, prop in properties(schema).items() if "generated" in prop
        }
        # Historical planner annotations are not active generated-column or
        # index declarations in the public document schema. Qualify direct
        # expressions independently of those annotations, but never claim
        # generated-column reads/writes or path aliases from an inert profile.
        uses_generated = any(
            re.search(r"\b" + re.escape(name) + r"\b", case["sql"], re.I)
            for name in generated_names
        )
        if "x-antfly-column-name" in raw or (
            generated_names and (not annotation_only or uses_generated)
        ):
            excluded.append(
                {
                    "id": case["id"],
                    "reason": "native generated/alias owner profile required",
                }
            )
            continue
        try:
            with db.transaction(force_rollback=True):
                props = properties(schema)
                create_table(db, "docs", props, seeds, identity=True)
                # SQL NULL and a missing document property are different
                # physical states. PostgreSQL UPDATE OF triggers expose the
                # actual assignment columns without parsing/rewriting the
                # source SQL or guessing from unchanged post-image values.
                db.execute(
                    "CREATE TEMP TABLE field_updates (identity text, field text)"
                )
                db.execute("""CREATE FUNCTION pg_temp.record_field_update() RETURNS trigger
                    LANGUAGE plpgsql AS $$ BEGIN
                    INSERT INTO pg_temp.field_updates VALUES (NEW._id, TG_ARGV[0]);
                    RETURN NEW; END $$""")
                for index, name in enumerate(props):
                    db.execute(
                        sql.SQL(
                            "CREATE TRIGGER {} AFTER UPDATE OF {} ON public.docs FOR EACH ROW EXECUTE FUNCTION pg_temp.record_field_update({})"
                        ).format(
                            sql.Identifier(f"field_{index}"),
                            sql.Identifier(name),
                            sql.Literal(name),
                        )
                    )
                entry = execute(db, case)
                assignments = set(
                    db.execute(
                        "SELECT identity, field FROM pg_temp.field_updates"
                    ).fetchall()
                )
                final = db.execute("SELECT * FROM docs ORDER BY _id").fetchmany(
                    ROW_LIMIT + 1
                )
                if len(final) > ROW_LIMIT or set(row[0] for row in final) - {
                    seed["key"] for seed in seeds
                }:
                    raise ValueError("insert identity/default profile required")
                stored = {row[0]: row[1:] for row in final}
                expected = []
                for seed in seeds:
                    if seed["key"] not in stored:
                        continue
                    value = deepcopy(seed["value"])
                    for name, cell in zip(props, stored[seed["key"]], strict=True):
                        cell = encoded(cell)
                        original = seed["value"].get(name)
                        if (
                            type(original) is int
                            and isinstance(cell, float)
                            and cell.is_integer()
                            and int(cell) == original
                        ):
                            cell = original
                        if (
                            name in seed["value"]
                            or cell is not None
                            or (seed["key"], name) in assignments
                        ):
                            value[name] = cell
                    expected.append({"key": seed["key"], "value": value})
                native_schema = deepcopy(schema)
                for metadata in properties(native_schema).values():
                    if metadata.get("type") != "json":
                        continue
                    # The source uses a historical relational-only shorthand
                    # for an object-valued document property. Publish the
                    # current document JSON Schema shape explicitly, retain
                    # the source schema separately and grant no index proof.
                    metadata["type"] = "object"
                    metadata["additionalProperties"] = True
                entry.update(schema=schema, native_schema=native_schema, final=expected)
                if seeds != SEEDS:
                    entry["seeds"] = seeds
                entries.append(entry)
        except (psycopg.Error, ValueError, KeyError, TypeError) as error:
            if (
                annotation_only
                and case["id"] in DOCUMENT_NEGATIVE_IDS
                and isinstance(error, psycopg.Error)
                and error.sqlstate
            ):
                native_schema = deepcopy(schema)
                for metadata in properties(native_schema).values():
                    if metadata.get("type") == "json":
                        metadata.update(type="object", additionalProperties=True)
                entry = {
                    "id": case["id"],
                    "schema": schema,
                    "native_schema": native_schema,
                    "sqlstate": error.sqlstate,
                    "final": deepcopy(seeds),
                }
                if seeds != SEEDS:
                    entry["seeds"] = seeds
                entries.append(entry)
            else:
                excluded.append({"id": case["id"], "reason": str(error)})
    return {
        "format": 2,
        "reference": "PostgreSQL exact SQL",
        "profile": "guarded-document-field-mutations",
        "seeds": SEEDS,
        "entries": entries,
        "excluded": excluded,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "campaign",
        choices=[
            "read",
            "digest_read",
            "text_read",
            "numeric_window",
            "typed_array_read",
            "aggregate_read",
            "set_read",
            "join_read",
            "document",
            "document_projection",
            "lateral",
            "mutation",
            "correlated_mutation",
        ],
    )
    parser.add_argument(
        "--check",
        type=Path,
        help="verify only golden IDs; never silently exclude a failing case",
    )
    parser.add_argument(
        "--include",
        action="append",
        default=[],
        help="extend a checked golden with an exact manifest ID; existing contracts must still match",
    )
    parser.add_argument(
        "--constraint-profile",
        choices=["base", "unique-email", *INDEX_OWNER_PROFILES],
        default="base",
        help="explicit mutation constraint-owner profile (does not rewrite source SQL)",
    )
    parser.add_argument(
        "--only-id",
        action="append",
        default=[],
        help="generate an explicit unchanged source cohort; cannot narrow a checked golden",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="write generated reference JSON instead of stdout; incompatible with --check",
    )
    args = parser.parse_args()
    if args.output and args.check:
        parser.error("--output cannot overwrite a checked golden")
    if args.only_id and (args.check or args.include):
        parser.error("--only-id cannot narrow a checked golden")
    if args.constraint_profile != "base" and args.campaign != "mutation":
        parser.error("constraint profiles require the mutation campaign")
    if args.include and not args.check:
        parser.error("--include requires a checked baseline golden")
    manifest_name = (
        "document" if args.campaign == "document_projection" else args.campaign
    )
    manifest = json.loads((FIXTURES / f"sql_{manifest_name}_campaign.json").read_text())
    if args.campaign == "document_projection":
        supplement = json.loads(
            (FIXTURES / "sql_document_projection_campaign.json").read_text()
        )
        manifest["entries"].extend(supplement["entries"])
        ids = [entry["id"] for entry in manifest["entries"]]
        if len(ids) != len(set(ids)):
            parser.error("document projection schemas contain duplicate IDs")
    requested = [entry["id"] for entry in manifest["entries"]]
    if args.only_id:
        requested = args.only_id
    expected = json.loads(args.check.read_text()) if args.check else None
    if expected:
        requested = [entry["id"] for entry in expected["entries"]]
        requested.extend(args.include)
        if expected.get("reference") != "PostgreSQL exact SQL":
            parser.error("golden must declare the PostgreSQL oracle")
    known = {entry["id"] for entry in manifest["entries"]}
    if (
        not requested
        or len(requested) != len(set(requested))
        or not set(requested) <= known
    ):
        parser.error("golden requires unique nonempty campaign IDs")
    inventory = json.loads((FIXTURES / "sql_parity_inventory.json").read_text())[
        "entries"
    ]
    cases = [case for case in inventory if case["id"] in set(requested)]
    with postgres() as db:
        if args.campaign in {
            "read",
            "digest_read",
            "text_read",
            "numeric_window",
            "typed_array_read",
            "aggregate_read",
            "set_read",
            "lateral",
            "join_read",
            "mutation",
            "correlated_mutation",
        }:
            profile = (
                join_read_profile()
                if args.campaign == "join_read"
                else text_read_profile()
                if args.campaign == "text_read"
                else numeric_window_profile()
                if args.campaign == "numeric_window"
                else set_read_profile()
                if args.campaign == "set_read"
                else typed_array_read_profile()
                if args.campaign == "typed_array_read"
                else aggregate_read_profile()
                if args.campaign == "aggregate_read"
                else mutation_profile(args.constraint_profile)
                if args.campaign == "mutation"
                else json.loads(
                    (
                        FIXTURES / f"sql_{args.campaign}_campaign_profile.json"
                    ).read_text()
                )
            )
            result = (
                mutation_reference
                if args.campaign in {"mutation", "correlated_mutation"}
                else read_reference
            )(db, cases, profile)
        else:
            result = document_reference(
                db,
                cases,
                {entry["id"]: entry["schema"] for entry in manifest["entries"]},
                annotation_only=args.campaign == "document_projection",
            )
        result["server_version"] = db.info.server_version
    if expected:
        if result["excluded"]:
            parser.error(f"PostgreSQL rejected golden IDs: {result['excluded']}")
        extended = deepcopy(result) if args.include else None
        if extended:
            old_ids = {entry["id"] for entry in expected["entries"]}
            result["entries"] = [
                entry for entry in result["entries"] if entry["id"] in old_ids
            ]
        for output in (result, expected):
            output.pop("excluded", None)
            output.pop("server_version", None)
            for entry in output["entries"]:
                normalize_ordered_contract(entry)
        if result != expected:
            parser.error("PostgreSQL reference drift")
        if extended:
            print(json.dumps(extended, indent=2, allow_nan=False))
            return
        print(
            f"Verified {len(result['entries'])} exact PostgreSQL {args.campaign} contracts"
        )
    else:
        rendered = json.dumps(result, indent=2, allow_nan=False) + "\n"
        if args.output:
            if result["excluded"] or len(result["entries"]) != len(requested):
                parser.error(
                    f"reference not written: requested source contracts failed: {result['excluded']}"
                )
            args.output.write_text(rendered)
            print(
                f"Wrote {len(result['entries'])} exact PostgreSQL contracts to {args.output}"
            )
        else:
            print(rendered, end="")


if __name__ == "__main__":
    main()
