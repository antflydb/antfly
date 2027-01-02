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

"""Flag direct scratch writers and storage key envelope bypasses for review."""

import ast
import hashlib
import json
import os
import re
import shlex
import tempfile
import unittest
from collections import Counter
from functools import cached_property
from pathlib import Path

from check_zig_checksum_usage import SKIP_DIRS, Token, delimiter_pairs, tokens

ROOT = Path(__file__).resolve().parents[2] / "zig/pkg"
WRITERS = {
    "appendFileAbsolute",
    "appendFileAbsoluteChecked",
    "beginAtomicWrite",
    "beginAtomicWriteWithPermit",
    "copyFile",
    "copyFileAbsolute",
    "copyFileDurablePortable",
    "copyDirectoryDurablePortable",
    "updateFile",
    "createMemoryMap",
    "mmap",
    "createFile",
    "createFileAbsolute",
    "createFileAtomic",
    "createFilePortable",
    "writeFile",
    "writeFileAbsolute",
    "atomicFile",
    "NativeStorage",
    "IoStorage",
    "writePositional",
    "writePositionalAll",
    "writeStreaming",
    "writeStreamingAll",
    "writerStreaming",
}
# An index can acquire a raw mapping or invoke an adapter callback without
# opening a file itself. Include those paths outside the storage packages too.
ARTIFACT_CALLBACKS = {
    "write_file_absolute",
    "append_file_absolute",
    "append_file_absolute_checked",
    "begin_atomic_write",
    "finish_mapped",
    "finish_source",
    "map_immutable_artifact",
    "map_fresh_immutable_artifact",
    "open_immutable_source",
    "open_leased_immutable_source",
}
ARTIFACT_IO = ARTIFACT_CALLBACKS | {
    # A retained generation may add a dependency without copying any bytes.
    "hardLink",
    "finishMapped",
    "finishSource",
    "mapImmutableArtifact",
    "mapFreshImmutableArtifact",
    "mapDirectImmutableArtifact",
    "mapValidatedImmutableArtifact",
    "openImmutableSource",
    "openLeasedImmutableSource",
    "privateScratchDirectory",
    "authenticatedScratchDirectory",
    "scratchDirectory",
}
# Existing files can be opened for writing, including through a mapped view.
OPERATOR_IO = WRITERS | {
    "openFile",
    "openFileAbsolute",
    "openFilePortable",
    "writeStored",
    "writer",
    "initWithPersistence",
    "initWithPolicyAndResources",
}
RANGE_CACHE = "antfly-embedded/src/serverless/query/lake_parquet_rowgroup.zig"
QUERY_CACHE = "antfly/src/serverless/query/cache.zig"
# Each entry covers one operation. Adding another write in the same function
# requires review too. Remove staging entries as storage takes ownership.
REVIEWED = [
    ("antfly-embedded/src/sql/spill.zig", "create", "createFile"),  # sealed pages
    # One background job and the contiguous and extent-backed ciphertext paths.
    ("antfly-embedded/src/sql/spill.zig", "write", "writePositionalAll"),
    ("antfly-embedded/src/sql/spill.zig", "writeStored", "writePositionalAll"),
    ("antfly-embedded/src/sql/spill.zig", "writeStored", "writePositionalAll"),
    ("antfly-embedded/src/sql/spill.zig", "writeStored", "writeStored"),
    ("antfly/src/api/sql/copy/io.zig", "open", "openFile"),  # COPY input
    ("antfly/src/api/sql/copy/io.zig", "open", "createFile"),  # explicit COPY output
    ("antfly/src/api/sql/copy/server.zig", "write", "writerStreaming"),  # same endpoint
    ("antfly/src/api/lake_execution_qualification_support.zig", "set", "writeFile"),
    # Cursor.openFile selects an ordered tree range by file number.
    *[("antfly/src/api/lake_index_public_order.zig", "next", "openFile")] * 3,
    ("antfly-embedded/src/common/lake_cache_key.zig", "publish", "createFileAtomic"),
    ("antfly-embedded/src/common/lake_cache_key.zig", "publish", "writeStreamingAll"),
    ("antfly-embedded/src/common/lake_cache_key.zig", "audit", "openFile"),
    # The runtime probe inherits the same node policy as the HTTP server.
    (
        "antfly-embedded/src/serverless/query/lake_serving_cache.zig",
        "initForNode",
        "initWithPersistence",
    ),
    (
        "antfly-embedded/src/serverless/query/lake_serving_cache.zig",
        "initializePersistent",
        "initWithPolicyAndResources",
    ),
    # Only plaintext owners can map entries. Both formats share the bounded
    # positional reader and atomic publication path.
    (RANGE_CACHE, "readMapped", "openFile"),
    (RANGE_CACHE, "readMapped", "mmap"),
    (RANGE_CACHE, "initializeInventory", "createFile"),
    (RANGE_CACHE, "saveInventoryCheckpoint", "createFile"),
    (RANGE_CACHE, "saveInventoryCheckpoint", "writePositionalAll"),
    (RANGE_CACHE, "saveInventoryCheckpoint", "writePositionalAll"),
    (RANGE_CACHE, "persistentObjectRangeReadEntryWithIoAlloc", "openFileAbsolute"),
    (RANGE_CACHE, "persistentObjectRangeReadEntryWithIoAlloc", "openFile"),
    (
        RANGE_CACHE,
        "persistentObjectRangeWriteFilePartsAtomicallyWithIo",
        "createFileAbsolute",
    ),
    (RANGE_CACHE, "persistentObjectRangeWriteFilePartsAtomicallyWithIo", "createFile"),
    (RANGE_CACHE, "persistentObjectRangeWriteFilePartsAtomicallyWithIo", "writer"),
    (RANGE_CACHE, "persistentCachedKeyProtected", "openFile"),
    # The serverless runtime opens this disk tier only when the node
    # permits plaintext caching. The graph fixture writes a test range.
    (QUERY_CACHE, "initWithConfig", "createFilePortable"),
    (QUERY_CACHE, "advanceCacheCoordinationGeneration", "writePositionalAll"),
    (QUERY_CACHE, "acquireCacheWriteOwnerLease", "createFilePortable"),
    (QUERY_CACHE, "reserveTempFile", "createFilePortable"),
    (QUERY_CACHE, "writeReservedTempFileWithCancellation", "openFileAbsolute"),
    (QUERY_CACHE, "writeReservedTempFileWithCancellation", "openFile"),
    (QUERY_CACHE, "writeReservedTempFileWithCancellation", "writer"),
    (QUERY_CACHE, "tryAcquireCachePublicationLease", "createFilePortable"),
    (QUERY_CACHE, "removeUnlockedCacheWrite", "openFile"),
    (QUERY_CACHE, "cacheWriteOwnerState", "openFileAbsolute"),
    (QUERY_CACHE, "cacheWriteOwnerState", "openFile"),
    (QUERY_CACHE, "pruneDeadCacheWriteOwnerLeases", "openFile"),
    (QUERY_CACHE, "cacheRecordFramingValid", "openFile"),
    (QUERY_CACHE, "openFilePath", "openFileAbsolute"),
    (QUERY_CACHE, "openFilePath", "openFile"),
    (QUERY_CACHE, "overwriteFile", "createFilePortable"),
    (QUERY_CACHE, "overwriteFile", "writer"),
    (
        "antfly/src/serverless/query/graph_metric_reader.zig",
        "testAuthenticatedMetricReadsWithPrefix",
        "createFile",
    ),
    # Bootstrap reads a private seed. The two writers are socket streams.
    ("antfly/src/pgwire/selinux_bootstrap.zig", "readSeed", "openFileAbsolute"),
    ("antfly/src/pgwire/server.zig", "readCancelProbe", "writer"),
    ("antfly/src/pgwire/server.zig", "serveConnection", "writer"),
    # Overlay forwards only to encrypted ScratchStorage.
    ("antfly/src/api/lake_index_native_files.zig", "copy", "beginAtomicWrite"),
    ("antfly/src/api/lake_index_native_files.zig", "append", "appendFileAbsolute"),
    ("antfly/src/api/lake_index_native_files.zig", "atomicWrite", "beginAtomicWrite"),
    ("antfly/src/api/lake_index_native_files.zig", "write", "writeFileAbsolute"),
]


class PolicySource:
    """Share one Zig file within its I/O audit, never across files or runs."""

    def __init__(self, text):
        self.text = text

    @cached_property
    def raw(self):
        ts = tokens(self.text)
        return ts, delimiter_pairs(ts)

    @cached_property
    def selectors(self):
        if "@field" not in self.text:
            return self.raw
        ts, pairs = self.raw
        # Operations must still observe the literal @field form. Only the
        # module alias scanner wants the equivalent dotted selector.
        normalized = normalize_selectors(ts.copy(), pairs)
        return normalized, delimiter_pairs(normalized)


def operations(
    source,
    methods=WRITERS,
    *,
    receiver=None,
    check_binding=False,
    writes_only=(),
    bare=(),
    file_renames=False,
):
    methods = methods | {"protect_pages"}
    names = methods | set(bare)
    if check_binding:
        names.add("storage_binding")
    syntax = source if isinstance(source, PolicySource) else PolicySource(source)
    if not any(name in syntax.text for name in names):
        return
    ts, pairs = syntax.raw
    skip_until = -1
    functions = []
    function = None
    for i, token in enumerate(ts):
        if i <= skip_until:
            continue
        if token.kind == "identifier" and token.value == "test":
            body = i + 1
            if body < len(ts) and ts[body].kind == "string":
                body += 1
            if body < len(ts) and ts[body].value == "{":
                skip_until = pairs[body]
        if token.value == "fn" or (functions and functions[-1][0] < i):
            function = enclosing_function(ts, pairs, functions, i)
        if file_renames and token.value == "rename":
            # Catalog operations also use an enum tag and union arm named
            # .rename. Count actual calls (including plain libc calls) and
            # captured members such as std.Io.Dir.rename or getDir().rename.
            call = i + 1 < len(ts) and ts[i + 1].value == "("
            member = (
                i >= 2
                and ts[i - 1].value == "."
                and (
                    ts[i - 2].kind == "identifier"
                    and ts[i - 2].value
                    not in {"return", "else", "catch", "or", "and", "break", "orelse"}
                    or ts[i - 2].value in {")", "]", "?", "*"}
                )
            )
            if member or (call and (not i or ts[i - 1].value != "fn")):
                yield function, token.value
            continue
        if token.value in bare and i and ts[i - 1].value != "fn":
            yield function, token.value
            continue
        # A literal @field can name a file method or a policy field without a
        # dotted reference. Require review even when the method is aliased.
        if token.value == "@unionInit" and receiver is None and i + 1 in pairs:
            # The second argument is the field name. Skip type expressions
            # with nested calls and commas.
            arg = i + 2
            while arg < pairs[i + 1] and ts[arg].value != ",":
                arg = pairs[arg] + 1 if ts[arg].value in ("(", "[", "{") else arg + 1
            if arg + 1 < pairs[i + 1]:
                field = ts[arg + 1]
                if field.kind == "string" and field.value[1:-1] in methods:
                    yield function, "@unionInit:" + field.value[1:-1]
        if token.value == "@field" and receiver is None and i + 1 in pairs:
            last = pairs[i + 1] - 1
            field = ts[last - 1] if ts[last].value == "," else ts[last]
            if field.kind == "string" and field.value[1:-1] in methods:
                yield function, "@field:" + field.value[1:-1]
        if (
            check_binding
            and token.value == "storage_binding"
            and ts[i + 1].value == "="
        ):
            yield function, binding_assignment(ts, pairs, i)
            continue
        if token.value == "protect_pages" or (
            i and ts[i - 1].value == "." and token.value in methods
        ):
            # Checking for an optional adapter capability does not obtain
            # the callback. Count captures, registrations and direct calls.
            if (
                token.value in ARTIFACT_CALLBACKS
                and i + 3 < len(ts)
                and ts[i + 1].value in {"!", "="}
                and ts[i + 2].value == "="
                and ts[i + 3].value == "null"
            ):
                continue
            # File.writer takes an I/O context and buffer. Ignore fields and
            # zero-argument in-memory writer accessors.
            if token.value == "writer" and (
                i + 1 >= len(ts) or ts[i + 1].value != "(" or pairs[i + 1] == i + 2
            ):
                continue
            # The lexer splits => and == into separate tokens.
            if token.value in writes_only and (
                ts[i + 1].value != "=" or ts[i + 2].value in ("=", ">")
            ):
                continue
            if receiver and (i < 2 or ts[i - 2].value != receiver):
                continue
            if check_binding and token.value in methods and ts[i + 1].value == "=":
                yield function, binding_assignment(ts, pairs, i)
            else:
                yield function, token.value


def binding_assignment(ts, pairs, i):
    """Keep the whole binding, including any fallback after a valid prefix."""
    end = i + 2
    while end < len(ts) and ts[end].value not in {",", ";", "}"}:
        end = pairs[end] + 1 if ts[end].value in {"(", "[", "{"} else end + 1
    return " ".join(token.value for token in ts[i:end])


def record_operations(source):
    """Find direct module references and simple Zig aliases for the record API."""
    if "secret_record" not in source:
        return
    ts = policy_tokens(source)
    pairs = delimiter_pairs(ts)
    values = [token.value for token in ts]
    aliases = set()
    skip = -1
    for i, name in enumerate(values):
        if i <= skip:
            continue
        if name == "test" and ts[i].kind == "identifier":
            body = i + (2 if ts[i + 1].kind == "string" else 1)
            if values[body : body + 1] == ["{"]:
                skip = pairs[body]
                continue
        if name == "const":
            target = namespace_alias_target(ts, pairs, i)
            if target is not None and values[target] == "common_secret_record":
                aliases.add(values[i + 1])
        end = i + 1
        if (
            name == "@import"
            and values[i + 1 : i + 2] == ["("]
            and values[i + 2].endswith('secret_record.zig"')
        ):
            end = i + 4
        elif name not in aliases and name != "common_secret_record":
            continue
        if values[end : end + 1] == ["."]:
            method = values[end + 1]
            if method in ("open", "seal", "KeyEnvelope"):
                yield method
        elif i >= 3 and values[i - 3] == "const" and values[i - 1] == "=":
            aliases.add(values[i - 2])


def namespace_alias_target(ts, pairs, i):
    """Return the last token of a simple or qualified Zig alias declaration."""
    j = i + 2
    if [t.value for t in ts[j : j + 2]] == [":", "type"]:
        j += 2
    if j + 1 >= len(ts) or ts[j].value != "=":
        return None
    j += 1
    if ts[j].value == "@import":
        j = pairs[j + 1]
    elif ts[j].kind != "identifier":
        return None
    while (
        j + 2 < len(ts)
        and ts[j + 1].value == "."
        and ts[j + 2].kind in ("identifier", "quoted_identifier")
    ):
        j += 2
    return j if j + 1 < len(ts) and ts[j + 1].value == ";" else None


def policy_tokens(source):
    """Normalize literal @field selectors before tracing namespace aliases."""
    ts = tokens(source)
    if "@field" not in source:
        return ts
    return normalize_selectors(ts, delimiter_pairs(ts))


def normalize_selectors(ts, pairs):
    skip = set()
    for i, token in enumerate(ts):
        if token.value != "@field" or i + 1 not in pairs:
            continue
        end = pairs[i + 1]
        if ts[end - 1].value == ",":
            end -= 1
        if end <= i + 4 or ts[end - 2].value != "," or ts[end - 1].kind != "string":
            continue
        field = ts[end - 1]
        ts[end - 2] = Token("punct", ".", ts[end - 2].offset)
        ts[end - 1] = Token("identifier", field.value[1:-1], field.offset)
        skip.update((i, i + 1))
        skip.update(range(end, pairs[i + 1] + 1))
    return [t for i, t in enumerate(ts) if i not in skip]


def module_references(source, module, modules, methods):
    """Find uses of module operations through imports and simple Zig aliases."""
    syntax = source if isinstance(source, PolicySource) else PolicySource(source)
    if module is not None and module not in syntax.text:
        return
    if not any(method in syntax.text for method in methods):
        return
    ts, pairs = syntax.selectors
    modules = set(modules)
    imports = {
        pairs[i + 1]
        for i, t in enumerate(ts)
        if module is not None
        and t.value == "@import"
        and ts[i + 2].value.endswith(module + '.zig"')
    }
    aliases = {}
    for i, token in enumerate(ts):
        if token.value == "const":
            target = namespace_alias_target(ts, pairs, i)
            if target in imports:
                modules.add(ts[i + 1].value)
            elif target is not None:
                aliases.setdefault(ts[target].value, set()).add(ts[i + 1].value)
    pending = list(modules)
    while pending:
        names = aliases.get(pending.pop(), set()) - modules
        modules.update(names)
        pending.extend(names)

    functions = []
    skip = -1
    for i, token in enumerate(ts):
        if i <= skip:
            continue
        if token.value == "test" and token.kind == "identifier":
            body = i + (2 if ts[i + 1].kind == "string" else 1)
            if ts[body].value == "{":
                skip = pairs[body]
                continue
        if token.value == "fn" or (functions and functions[-1][0] < i):
            enclosing_function(ts, pairs, functions, i)
        if token.value not in methods or i < 2 or ts[i - 1].value != ".":
            continue
        if i - 2 in imports or ts[i - 2].value in modules:
            yield functions[-1][1] if functions else None, ts, pairs, i


def generation_manifest_overrides(source, methods, owners):
    """Flag generation calls that don't forward the mount's whole context.

    Context-free helpers are useful in Zig tests, but a production alias of a
    helper would let a repair, audit or publish path bypass the mounted owner.
    """
    modules = {
        "index_generation_manifest",
        "storage_db_derived_index_generation_manifest",
    }
    for function, ts, pairs, i in module_references(
        source, "index_generation_manifest", modules, methods
    ):
        token = ts[i]
        if ts[i + 1].value != "(":
            yield function, token.value, None  # indirect reference
            continue
        end = i + 2
        while end < pairs[i + 1] and ts[end].value != ",":
            end = pairs[end] + 1 if ts[end].value in {"(", "[", "{"} else end + 1
        context = "".join(t.value for t in ts[i + 2 : end])
        if token.value.endswith("WithStorage") and context == owners.get(
            function, owners.get("*")
        ):
            continue
        yield function, token.value, context


def fresh_search_requests(source):
    """Detect explicit and inferred SearchRequest constructors outside Zig tests."""
    if "SearchRequest" not in source:
        return
    ts = policy_tokens(source)
    pairs = delimiter_pairs(ts)
    values = [t.value for t in ts]
    # Zig declarations can follow their uses. Resolve local type aliases
    # before walking functions, including chains of renamed imports.
    types = {"SearchRequest"}
    aliases = {}
    for i, value in enumerate(values):
        if value == "const":
            target = namespace_alias_target(ts, pairs, i)
            if target is not None:
                aliases.setdefault(values[target], set()).add(values[i + 1])
    pending = list(types)
    while pending:
        names = aliases.get(pending.pop(), set()) - types
        types.update(names)
        pending.extend(names)

    skip = -1
    for i, value in enumerate(values):
        if i <= skip:
            continue
        if value == "test":
            body = i + (2 if ts[i + 1].kind == "string" else 1)
            if values[body] == "{":
                skip = pairs[body]
        if value != "fn" or ts[i + 1].kind != "identifier":
            continue
        name = values[i + 1]
        start = pairs[i + 2] + 1
        body = start
        while body < len(ts) and values[body] not in ("{", ";"):
            body += 1
        if body == len(ts) or values[body] != "{":
            continue
        skip = pairs[body]
        for j in range(body + 1, skip):
            if values[j] in types and (
                values[j + 1] == "{" or values[j + 1 : j + 4] == ["=", ".", "{"]
            ):
                yield name
            if values[body - 1] in types and values[j : j + 3] == [
                "return",
                ".",
                "{",
            ]:
                yield name


def shared_proof_sources(zig):
    """Include first-party entry points, tools and fixtures outside package src."""
    yield from first_party_sources(
        zig, {("pkg", "antfly", "src"), ("pkg", "antfly-embedded", "src")}
    )


def first_party_sources(zig, omitted):
    def fail(error):
        raise error

    for parent, directories, files in os.walk(zig, onerror=fail):
        root = Path(parent)
        parts = root.relative_to(zig).parts
        directories[:] = [
            name
            for name in directories
            if not name.startswith(".")
            and name not in SKIP_DIRS
            and not (not parts and name in {"zig-pkg", "deps"})
            and parts + (name,) not in omitted
        ]
        for name in files:
            if name.endswith(".zig"):
                yield root / name


def enclosing_function(ts, pairs, functions, i):
    """Track lexical owners through nested functions and module-level aliases."""
    while functions and functions[-1][0] < i:
        functions.pop()
    if ts[i].kind == "identifier" and ts[i].value == "fn" and ts[i + 2].value == "(":
        body = pairs[i + 2] + 1
        while body < len(ts) and ts[body].value != ";":
            # A return type can include error{...}!T or a type expression.
            if ts[body].value == "{" and ts[body - 1].value not in {
                "error",
                "struct",
                "union",
                "enum",
            }:
                functions.append((pairs[body], ts[i + 1].value))
                break
            body = pairs[body] + 1 if ts[body].value in {"(", "[", "{"} else body + 1
    return functions[-1][1] if functions else None


def primitive_proof_operations(source, *, signing=False):
    """Track primitive proof references, including imports renamed in the file."""
    operations = (
        {"KeyPair", "SecretKey", "Signer", "key_blinding"}
        if signing
        else {"verify", "Signature", "Verifier", "init", "verifyBatch", "BatchElement"}
    )
    markers = operations if signing else (operations - {"init"}) | {"PqVerifier"}
    if not any(token in source for token in markers):
        return
    aliases = {
        "storage_db_root_signing_identity": "root",
        "root_signing_identity.zig": "root",
        "mldsa87.zig": "pq_codec",
        "Ed25519": "ed25519",
        "EcdsaP256Sha256": "ecdsa",
        "EcdsaP256Sha3_256": "ecdsa",
        "EcdsaP384Sha384": "ecdsa",
        "EcdsaP384Sha3_384": "ecdsa",
        "EcdsaSecp256k1Sha256": "ecdsa",
        "EcdsaSecp256k1Sha256oSha256": "ecdsa",
        "MLDSA44": "mldsa44",
        "MLDSA65": "mldsa65",
        "MLDSA87": "mldsa87",
        "PqVerifier": "pq_verifier",
    }
    if not any(name in source for name in aliases):
        return
    ts = policy_tokens(source)
    pairs = delimiter_pairs(ts)

    def namespace(index):
        if ts[index].value == ")":
            opening = pairs[index]
            if opening and ts[opening - 1].value == "@import":
                return ts[opening + 1].value.strip('"').split("/")[-1]
        return ts[index].value

    skip = -1
    functions = []
    references = []
    assignments = []
    for i, token in enumerate(ts):
        if i <= skip or token.kind not in ("identifier", "quoted_identifier"):
            continue
        if token.value == "test":
            body = i + 1
            if ts[body].kind == "string":
                body += 1
            if ts[body].value == "{":
                skip = pairs[body]
            continue
        owner = enclosing_function(ts, pairs, functions, i)
        if token.value in operations and i >= 2 and ts[i - 1].value == ".":
            # Size declarations in wire formats do not construct a verifier.
            if (
                token.value == "Signature"
                and i + 2 < len(ts)
                and ts[i + 1].value == "."
                and ts[i + 2].value == "encoded_length"
            ):
                continue
            references.append((owner, namespace(i - 2), token.value))
        if token.value == "const":
            target = namespace_alias_target(ts, pairs, i)
            if target is not None:
                assignments.append((ts[i + 1].value, namespace(target)))
    while True:
        before = len(aliases)
        for alias, target in assignments:
            if target in aliases:
                aliases.setdefault(alias, aliases[target])
        if len(aliases) == before:
            break
    operations_by_kind = {
        "root": {"verify"},
        "pq_codec": {"verify"},
        "pq_verifier": {"init", "verify"},
    }
    for owner, name, operation in references:
        kind = aliases.get(name)
        if signing:
            if kind in {"ed25519", "ecdsa", "mldsa44", "mldsa65", "mldsa87"}:
                yield owner, kind
        elif kind in operations_by_kind:
            if operation in operations_by_kind[kind]:
                yield owner, kind
        elif kind and operation in {
            "Signature",
            "Verifier",
            "verifyBatch",
            "BatchElement",
        }:
            yield owner, kind


def argument_count(ts, pairs, opening):
    """Count Zig call arguments, ignoring nested commas and a trailing comma."""
    end = pairs[opening]
    j = opening + 1
    count = int(j < end)
    while j < end:
        if ts[j].value in ("(", "[", "{"):
            j = pairs[j]
        elif ts[j].value == "," and j + 1 < end:
            count += 1
        j += 1
    return count


def root_signing_calls(source):
    """Review loaded identities and receipt signers, including static calls."""
    if not (
        "sign" in source
        and re.search(r"\bsign(?:WithReplacement)?\b(?!\s*\.)", source)
        or "proof" in source
        and re.search(r'\bproof\s*\(|"proof"|SnapshotSigningDriver', source)
    ):
        return
    ts = policy_tokens(source)
    pairs = delimiter_pairs(ts)
    skip = -1
    functions = []
    signer_types = {
        "State",
        "PqIdentity",
        "Proof",
        "ConsensusProof",
        "Receipt",
        "ReadyReceipt",
        "CertifiedPreparation",
        "SignedSnapshotParent",
        "SignedPreparation",
        "SignedPage",
        "SignedPageRequest",
    }
    aliases = []
    references = []
    snapshot_drivers = {"SnapshotSigningDriver"}
    proof_references = []
    for i, token in enumerate(ts):
        if i <= skip:
            continue
        if token.value == "test":
            body = i + 1
            if ts[body].kind == "string":
                body += 1
            if ts[body].value == "{":
                skip = pairs[body]
            continue
        owner = enclosing_function(ts, pairs, functions, i)
        if token.value == "const":
            target = namespace_alias_target(ts, pairs, i)
            if target is not None:
                aliases.append((ts[i + 1].value, ts[target].value))
        if (
            token.value not in {"sign", "signWithReplacement", "proof"}
            or i < 2
            or ts[i - 1].value != "."
        ):
            continue
        if token.value == "proof":
            # SnapshotSigningDriver now owns the sign callback. Count
            # contextual issuance through the driver, including static calls
            # and aliases. Plain proof accessors take fewer than three args.
            receiver = ts[i - 2].value
            if ts[i + 1].value == "(":
                arity = argument_count(ts, pairs, i + 1)
                if arity >= 3:
                    yield owner, receiver + ".proof", arity
            else:
                proof_references.append((owner, receiver))
            continue
        # Replacement enrollment signs a different commitment and may
        # receive an explicit HybridProof as the first argument.
        if token.value == "signWithReplacement":
            arity = argument_count(ts, pairs, i + 1) if ts[i + 1].value == "(" else None
            yield owner, ts[i - 2].value + ".signWithReplacement", arity
            continue
        # Count all arities. ConsensusProof.sign takes four arguments,
        # and schema and checkpoint receipts take up to seven. Inferred
        # receivers and new adapters must not escape review by adding context.
        if ts[i + 1].value == "(":
            yield owner, ts[i - 2].value, argument_count(ts, pairs, i + 1)
            continue
        # A function pointer can be invoked under any name. Include bound
        # references and callbacks but skip unrelated numeric sign fields.
        j = i - 2
        while j >= 2 and ts[j - 1].value == ".":
            j -= 2
        bound = j > 0 and ts[j - 1].value == "=" and ts[i + 1].value in {";", ",", "}"}
        references.append((owner, ts[i - 2].value, bound))
    while True:
        before = len(signer_types) + len(snapshot_drivers)
        signer_types.update(name for name, target in aliases if target in signer_types)
        snapshot_drivers.update(
            name for name, target in aliases if target in snapshot_drivers
        )
        if len(signer_types) + len(snapshot_drivers) == before:
            break
    for owner, receiver in proof_references:
        if receiver in snapshot_drivers:
            yield owner, receiver + ".proof", None
    for owner, receiver, bound in references:
        if bound or receiver in signer_types:
            yield owner, receiver, None


def raw_proof_operations(source):
    """Inventory primitive calls and the adapters that handle raw proof bytes."""
    # A new use of a reviewed codec can still bypass an adapter's enrollment
    # or historical policy. Pin the enclosing function and count references
    # even when the call goes through a callback or a namespace alias.
    scoped = {
        "verifyRetainedClassical",
        "verifyReporterAtActivation",
        "signRaw",
        "signWithVerifier",
        "verifyRaw",
        "decodeSignature",
    }
    methods = scoped | {
        "verifyPq",
        "verifyPinnedPq",
        "signWithContext",
        "verifyWithContext",
        "signWithPublic",
    }
    if not any(name in source for name in methods | {"/mldsa87/"}):
        return
    ts = policy_tokens(source)
    pairs = delimiter_pairs(ts)
    skip = -1
    functions = []
    for i, token in enumerate(ts):
        if i <= skip:
            continue
        if token.kind == "identifier" and token.value == "test":
            body = i + 1
            if ts[body].kind == "string":
                body += 1
            if ts[body].value == "{":
                skip = pairs[body]
            continue
        owner = enclosing_function(ts, pairs, functions, i)
        if token.kind == "string" and "/mldsa87/" in token.value:
            yield "domain"
        # An adapter inside its owning module can reference an unqualified
        # function, including by storing it in a callback. Declarations
        # themselves do not issue or accept proofs.
        if (
            token.value not in methods
            or not i
            or ts[i - 1].value in {"fn", "const", "var"}
        ):
            continue
        if (
            token.value == "verifyPq"
            and ts[i + 1].value == "("
            and argument_count(ts, pairs, i + 1) < 4
        ):
            continue
        if token.value in scoped:
            yield f"{token.value}:{owner or '<module>'}"
        else:
            yield token.value


def dependency_report_operations(source):
    """Inspect each Zig initializer separately, including nested report members."""
    if "wrapping_key_id" not in source and "key_dependency" not in source:
        return
    ts = tokens(source)
    pairs = delimiter_pairs(ts)
    fields = []
    skip = -1
    for i, token in enumerate(ts):
        if i <= skip:
            continue
        if token.kind == "identifier" and token.value == "test":
            body = i + 1
            if ts[body].kind == "string":
                body += 1
            if ts[body].value == "{":
                skip = pairs[body]
            continue
        if token.value == "{":
            fields.append(set())
        elif token.value == "}":
            names = fields.pop()
            if (
                "wrapping_key_id" in names
                and names & {"cipher", "envelope_cipher"}
                and "key_dependency" not in names
            ):
                yield "unpaired cipher and key ID"
        elif token.value in {'"key_dependency"', '"wrapping_key_id"'}:
            if i >= 2 and ts[i - 2].value == "objectField" and ts[i - 1].value == "(":
                yield "manual JSON field"
        elif (
            fields
            and token.value
            in {"key_dependency", "wrapping_key_id", "cipher", "envelope_cipher"}
            and ts[i - 1].value == "."
            and ts[i + 1].value == "="
            and ts[i - 2].value in {"{", ","}
        ):
            fields[-1].add(token.value)
            if token.value == "key_dependency":
                yield "descriptor initializer"


class HybridProofPolicy(unittest.TestCase):
    def test_schema_checkpoint_requires_both_verification_layers(self):
        source = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        # The snapshot validator contains a local reader with a nested get().
        snapshot = source.split("\nfn validateSchemaReaderSnapshotCut(", 1)[1].split(
            "\nfn ", 1
        )[0]
        self.assertTrue(list(operations(snapshot, {"verifyRecord"})))
        calls = set(operations(source, {"verifyRecord", "verifyGroup"}))
        self.assertIn(("verifySchemaValidationCheckpointTxn", "verifyRecord"), calls)
        self.assertIn(("verifySchemaValidationCheckpointTxn", "verifyGroup"), calls)
        self.assertIn(("installMetadataSnapshot", "verifyGroup"), calls)

    def test_schema_admission_binds_command_before_owner_verification(self):
        root = ROOT / "antfly/src/api"
        # All schema producers finalize the immutable plan at one boundary.
        # Keep the fence in the digest and verify every owner before encoding.
        self.assertEqual(
            [
                (path.relative_to(root).as_posix(), owner)
                for path in root.rglob("*.zig")
                for owner, _ in operations(path.read_text(), {"encodeBegin"})
            ],
            [("schema_validation/plan_builder.zig", "finalizePlan")],
        )
        source = (root / "schema_validation/plan_builder.zig").read_text()
        self.assertEqual(
            [
                name
                for owner, name in operations(
                    source, {"schema_command_fence", "init", "verifyFor", "encodeBegin"}
                )
                if owner == "finalizePlan"
            ],
            ["schema_command_fence", "init", "verifyFor", "encodeBegin"],
        )

    def test_literal_field_aliases_require_proof_and_search_review(self):
        source = """
            const Ed = @field(@import("std").crypto.sign, "Ed25519");
            const PQ = @field(std.crypto.sign.mldsa, "MLDSA87",);
            const Request: type = @field(api, "SearchRequest");
            fn issue() void {
                const Key = @field(Ed, "KeyPair");
                _ = PQ.@"SecretKey";
                _ = Request{};
            }
            fn accept() void {
                _ = @field(@field(std.crypto.sign, "Ed25519"), "Signature");
                _ = @field(@import("root_signing_identity.zig"), "verify");
            }
            test "fixture" { _ = @field(Ed, "Signature"); }
        """
        self.assertEqual(list(fresh_search_requests(source)), ["issue"])
        self.assertEqual(
            list(primitive_proof_operations(source, signing=True)),
            [("issue", "ed25519"), ("issue", "mldsa87")],
        )
        self.assertEqual(
            list(primitive_proof_operations(source)),
            [("accept", "ed25519"), ("accept", "root")],
        )

    def test_classical_signer_aliases(self):
        source = """
            const Ed = @import("std").crypto.sign.Ed25519;
            const Alias = Ed;
            fn make() void {
                const Pair = Alias.KeyPair;
                const key = Ed.SecretKey;
            }
            test "fixture" { _ = Ed.KeyPair; }
        """
        self.assertEqual(
            list(primitive_proof_operations(source, signing=True)),
            [("make", "ed25519"), ("make", "ed25519")],
        )

    def test_classical_streaming_and_batch_proof_operations(self):
        # Callers can receive a prebuilt stream or batch from another module.
        # These entry points need review even without a local signature decode.
        for member, signing in (
            ("Signer", True),
            ("key_blinding", True),
            ("Verifier", False),
            ("verifyBatch", False),
            ("BatchElement", False),
        ):
            with self.subTest(member=member):
                source = f"""
                    const Ed = @import("std").crypto.sign.Ed25519;
                    fn receipt() void {{ _ = @field(Ed, "{member}"); }}
                """
                self.assertEqual(
                    list(primitive_proof_operations(source, signing=signing)),
                    [("receipt", "ed25519")],
                )

    def test_ecdsa_proof_adapters_require_review(self):
        source = """
            const Scheme: type = std.crypto.sign.ecdsa.EcdsaP384Sha384;
            fn issue() void { _ = Scheme.KeyPair; }
            fn accept() void { _ = Scheme.Signature.fromBytes; }
            test "fixture" { _ = Scheme.KeyPair; }
        """
        self.assertEqual(
            list(primitive_proof_operations(source, signing=True)),
            [("issue", "ecdsa")],
        )
        self.assertEqual(
            list(primitive_proof_operations(source)), [("accept", "ecdsa")]
        )

    def test_pq_signers_outside_policy_require_review(self):
        source = """
            const Other: type = @import("std").crypto.sign.mldsa.MLDSA65;
            const Full = std.crypto.sign.mldsa.MLDSA87;
            fn sign() void { _ = Other.KeyPair; _ = MLDSA44.SecretKey; _ = Full.KeyPair; }
        """
        self.assertEqual(
            list(primitive_proof_operations(source, signing=True)),
            [("sign", "mldsa65"), ("sign", "mldsa44"), ("sign", "mldsa87")],
        )

    def test_loaded_root_signing_calls(self):
        source = """
            const Alias: type = Identity;
            const Identity = @import("root_signing_identity.zig").State;
            test "fixture" { _ = try root.sign(&digest); }
            fn issue() !void {
                _ = try self.root.sign(&hash(a, b),);
                _ = try @field(key, "sign")(.{a, b});
                _ = try Alias.sign(key, message);
                _ = try proof.signWithReplacement(id, root, pq, prior);
                const replacement = @field(HybridProof, "signWithReplacement");
                const issueFn = Identity.sign;
                _ = try pq.sign(message, domain);
                _ = try @field(self.proof, "sign")(root, hash(a, b),);
                _ = try Holder.sign(self.proof, root, digest);
                const issuePq = @field(signer.PqIdentity, "sign");
                _ = .{ .callback = Holder.sign };
                const Nested = struct {
                    fn helper() void { register(State.sign); }
                };
                register(Alias.sign);
                return Identity.sign;
                _ = .sign;
            }
        """
        self.assertEqual(
            list(root_signing_calls(source)),
            [
                ("issue", "root", 1),
                ("issue", "key", 1),
                ("issue", "Alias", 2),
                ("issue", "proof.signWithReplacement", 4),
                ("issue", "HybridProof.signWithReplacement", None),
                ("issue", "pq", 2),
                ("issue", "proof", 2),
                ("issue", "Holder", 3),
                ("issue", "Identity", None),
                ("issue", "PqIdentity", None),
                ("issue", "Holder", None),
                ("helper", "State", None),
                ("issue", "Alias", None),
                ("issue", "Identity", None),
            ],
        )

    def test_contextual_proof_writers_require_review(self):
        source = """
            const Adapter = detached.ConsensusProof;
            test "fixture" { _ = try Adapter.sign(family, root, pq, message); }
            fn attest() !void {
                _ = try detached.ConsensusProof.sign(family, root, pq, try digest(x, y));
                _ = try @field(Adapter, "sign")(family, root, pq, digest(x, y),);
                _ = try signer.sign(a, b, c, d, e, f, g, h);
                _ = try prepared.sign();
                register(Adapter.sign);
            }
        """
        self.assertEqual(
            list(root_signing_calls(source)),
            [
                ("attest", "ConsensusProof", 4),
                ("attest", "Adapter", 4),
                ("attest", "signer", 8),
                ("attest", "prepared", 0),
                ("attest", "Adapter", None),
            ],
        )

    def test_snapshot_signing_driver_keeps_proof_issuance_in_review(self):
        source = """
            const Local = Driver;
            const Driver = admission.SnapshotSigningDriver;
            fn attest() !void {
                _ = try driver.proof(a, expected, context);
                _ = try @field(remote, "proof")(a, expected, .{ .deadline_ns = limit });
                _ = try Local.proof(driver, a, expected, context);
                register(Local.proof);
                _ = candidate.proof(state);
            }
        """
        self.assertEqual(
            list(root_signing_calls(source)),
            [
                ("attest", "driver.proof", 3),
                ("attest", "remote.proof", 3),
                ("attest", "Local.proof", 4),
                ("attest", "Local.proof", None),
            ],
        )
        api = ROOT / "antfly/src/api"
        admission = (api / "replication_subscription_admission.zig").read_text()
        driver = admission.split("pub const SnapshotSigningDriver = struct {", 1)[1]
        issue = function_flow(driver, "proof")
        self.assertIn(
            'constissued=tryBoundary.call("sign",self.boundary_dispatch,self.sign,'
            ".{self.ptr,a,expected,context});",
            issue,
        )
        self.assertIn(
            "detached.requireCanonicalSignature(&issued.mldsa87)"
            "catchreturnerror.ReplicationCutoverAuthorityLost;returnissued;",
            issue,
        )
        receipts = (api / "replication_source_apply_attestation.zig").read_text()
        self.assertIn(
            "tryobserved.requireRequest(request);returnobserved;",
            function_flow(receipts, "observation"),
        )
        self.assertIn(
            "trydetached.requireCanonicalSlice(bytes);",
            function_flow(receipts, "requireRequest"),
        )

    def test_publication_receipts_check_live_encoding_before_return(self):
        api = ROOT / "antfly/src/api"
        proofs = (api / "logical_replication_publisher_attestation.zig").read_text()
        self.assertIn(
            "trydetached.requireCanonicalSlice(@field(self,field));",
            function_flow(proofs, "requireLiveEncoding"),
        )
        # Every publisher receipt with a signer must expose the same gate.
        for receipt in proofs.split(" = struct {")[1:]:
            body = receipt.partition("\n};")[0]
            if "pub const countersign = Evidence.countersign;" in body:
                self.assertIn(
                    "pub const requireLiveEncoding = Evidence.requireLiveEncoding;",
                    body,
                )
        worker = (api / "logical_replication_capture_worker.zig").read_text()
        routed = (api / "publication_routing.zig").read_text()
        for source, name in (
            (worker, "observe"),
            (routed, "fetchPreparedPublicationReceipt"),
        ):
            self.assertIn(
                "trykind.requireLiveEncoding(result);returnresult;",
                function_flow(source, name),
            )
        control = function_flow(worker, "control")
        self.assertIn(".collection=>tryresult.requireLiveEncoding(),", control)
        self.assertIn(".capture=>switch(result){", control)
        self.assertIn("inlineelse=>|receipt|tryreceipt.requireLiveEncoding(),", control)
        self.assertIn(".outbox_page=>{},", control)

    def test_remote_subscription_proof_checks_current_assignment_and_hybrid_key(self):
        fixture = (
            ROOT
            / "antfly/src/api/sql/testing/lifecycle/sql_replication_catalog_integration_test.zig"
        )
        verify = function_flow(fixture.read_text(), "verifyRemoteSubscriptionSigner")
        # The two extra calls in the signer inventory are refusal tests.
        # Only the assigned operation may issue the positive proof.
        cursor = 0
        for step in (
            "expectError(error.Forbidden,signer.proof(ctx.alloc,expected,.{.setting_admin=true}))",
            "varassigned=trypublicationWork(ctx)",
            "varstale=assigned;stale.metadata_work.?.generation+=1",
            "expectError(error.Forbidden,signer.proof(ctx.alloc,expected,stale))",
            "constproof=signer.proof(ctx.alloc,expected,assigned)",
            "tryproof.verify(expected)",
            "tryproof.verifyPq(&public)",
            "tryhybrid.verify(expected);tryhybrid.verifyPq(&public)",
            "expectEqualDeep(proof.identity,hybrid.identity)",
        ):
            cursor = verify.index(step, cursor) + len(step)

    def test_loaded_root_signer_inventory(self):
        # Counting primitive KeyPair references alone misses new proof issuance
        # via an existing signing identity. Pin the calling adapter as well
        # as the shared primitive that ultimately issues the signature.
        actual = Counter(
            (path.relative_to(ROOT).as_posix(), owner, receiver, arity)
            for path in ROOT.glob("*/src/**/*.zig")
            for owner, receiver, arity in root_signing_calls(path.read_text())
        )
        server = "antfly/src/"
        meta = server + "metadata/"
        lifecycle = meta + "sql/relation_lifecycle/"
        transport = server + "raft/transport/"
        reviewed = {
            "antfly-embedded/src/storage/db/relational/schema_change/schema_root_contract.zig": [
                ("signQualified", "root")
            ],
            server + "api/kernel_owner_source.zig": [("attestRelationBoot", "request")],
            server + "api/relational_fk_generation_publication.zig": [
                ("signNative", "root")
            ],
            server + "data/managed_replica.zig": [
                ("managedFileWorkRequest", "request")
            ],
            transport + "managed_checkpoint_activation.zig": [("issue", "root")],
            meta + "managed_replica_cohort.zig": [("sign", "root")],
            meta + "store_root_attestation.zig": [("sign", "root")],
            meta + "fk_initial_retirement_wire.zig": [("sign", "root")],
            meta + "detached_proof.zig": [("sign", "root")],
            meta + "managed_table_file.zig": [
                ("offer", "root"),
                ("sign", "root"),
                ("sign", "root"),
            ],
            meta + "standalone_native_owner.zig": [("signRoot", "root")],
            meta + "native_primary_readiness.zig": [("sign", "root")],
            meta + "replication_initialization_attestation.zig": [("signRoot", "root")],
            meta + "owner_root_attestation.zig": [("signRoot", "root")],
            meta + "store_root_enrollment.zig": [
                ("signWithReplacement", "legacy"),
                ("signWithReplacement", "root"),
            ],
            meta + "fk_initial_retirement_auth.zig": [("signRoot", "root")],
            meta + "schema_validation/source_outbox.zig": [("save", "root")],
            lifecycle + "attestation.zig": [("sign", "root"), ("signHybrid", "next")],
            lifecycle + "boot_wire.zig": [("sign", "root")],
            transport + "managed_cohort.zig": [
                (owner, "signer")
                for owner in (
                    "acceptOpen",
                    "acceptMembershipBarrier",
                    "requestMembershipBarrier",
                    "requestCheckpointActivation",
                    "acceptRotationReadiness",
                    "requestRotationReadiness",
                    "acceptRowActivation",
                    "establish",
                    "collectRowActivation",
                    "collectRowActivation",
                    "deliver",
                )
            ],
            transport + "managed_snapshot_peer.zig": [
                ("respond", "root"),
                ("respond", "root"),
                ("negotiateProof", "root"),
                ("negotiateProof", "root"),
                ("negotiateProof", "root"),
            ],
            # Out-of-line fixtures also run through the scanner.
            meta + "storage/apply_store.zig": [("testSchemaRootAdoption", "root")],
            lifecycle + "restore_terminal.zig": [
                ("testTerminalReopen", "replacement"),
                ("testTerminalReopen", "last"),
                ("testTerminalReopen", "before"),
                ("testTerminalReopen", "before"),
                ("testTerminalReopen", "other"),
            ],
            lifecycle + "target_images.zig": [
                ("testArchiveAcceptance", receiver)
                for receiver in ("adopted", "later", "reused", "invalid")
            ],
        }
        expected = Counter(
            (path, owner, receiver, 1)
            for path, calls in reviewed.items()
            for owner, receiver in calls
        )
        # A fresh Proof.sign(root, digest) only issues the classical component.
        # Track both its use and the ML-DSA dispatch, even when a caller uses
        # an already loaded identity. Entries pin function, receiver, argument
        # count (None for a callback), and number of occurrences.
        adapters = {
            server + "api/distributed_txn.zig": [
                ("boot", "SignedBinding", 2, 1),
                ("exerciseColdPublicationRecovery", ")", 2, 3),
                ("exerciseColdPublicationRecovery", "aborted_terminal", 2, 1),
            ],
            server + "api/kernel_owner_source.zig": [
                ("attestSchemaBootstrapAtRoot", "CertifiedPreparation", 4, 1),
                ("attestSnapshotParentMode", "SignedSnapshotParent", 6, 1),
                ("initializeRelationBindingForDescriptor", "SignedBinding", 2, 1),
                ("adoptedRelationBindingForDescriptorAtRoot", "SignedBinding", 2, 1),
                ("replaceNativeEmptyImageAtRoot", "SignedBinding", 2, 1),
                # Synthetic initialization and adoption for a failed-close test.
                ("qualifyVolatileFailedClose", "SignedBinding", 2, 2),
                # The shared retirement fixture signs one valid binding
                # and two substituted physical images using a test root.
                ("exerciseNativeRetirement", "SignedBinding", 2, 3),
                ("attestNativeSchemaOwnerAtRoot", "SignedNativeObservation", 3, 1),
                ("attestMode", "SignedRaftObservation", 3, 1),
                ("attestNativeFkReceiptOnLease", "template", 2, 1),
                ("attestNativeInitialChildReceipt", "template", 2, 1),
                ("attestNativeRestoreAcceptance", "proof", 2, 1),
            ],
            server + "api/logical_replication_publisher_attestation.zig": [
                ("countersign", "family", 2, 1),
                ("sign", "proof", 2, 7),
            ],
            server + "api/native_backup_repository.zig": [
                ("sign", "mldsa", 4, 1),
                ("sign", "slhdsa", 4, 1),
                ("publish", "Invocation", None, 1),
            ],
            server + "api/relational_fk_generation_publication.zig": [
                ("countersignNative", "generation_family", 2, 2),
            ],
            server + "api/relational_index/claim_delivery_test.zig": [
                ("splitDelivery", ")", 2, 1),
                ("splitDelivery", "proof", 2, 2),
            ],
            server + "api/relational_index/owner_execution.zig": [
                ("signClassical", ")", 2, 7),
                ("signNative", ")", 2, 2),
                ("signNative", "template", 2, 2),
                ("controlDirect", "proof", 2, 1),
                ("testSchedulerDeliveryFault", ")", 2, 1),
            ],
            server + "api/replication_source_apply_attestation.zig": [
                ("countersignReceipt", "family", 2, 1),
                ("sign", "proof", 2, 2),
            ],
            server + "api/sql/catalog/relation_lifetimes.zig": [
                ("sign", "common_relation_owner_authority", 6, 1),
                ("ownerMinter", "Bridge", None, 1),
            ],
            server
            + "api/sql/testing/lifecycle/sql_security_label_lifecycle_integration_test.zig": [
                ("verifySelinuxChallengeWire", "Approval", 2, 1),
            ],
            server + "api/sql/triggers/authority.zig": [
                ("sign", "authority", 5, 1),
                ("minter", "Bridge", None, 1),
            ],
            server + "data/managed_replica.zig": [
                ("ticketRequest", "request", 2, 1),
            ],
            transport + "managed_checkpoint_activation.zig": [
                ("issue", "signer", 6, 1),
            ],
            server + "data/managed_learner.zig": [
                ("exerciseReplacement", ")", 2, 2),
                ("exercise", ")", 2, 3),
                # Reopen under a new reporter before rotating the file.
                ("exercise", "request", 2, 1),
                ("seed", "proof", 3, 1),
            ],
            server + "data/storage/managed_decoder_lineage.zig": [
                ("signRow", "]", 1, 1),
                ("testLineage", "]", 1, 1),
                ("testLineage", "]", 2, 1),
            ],
            meta + "managed_successor_files.zig": [("install", "unsigned", 2, 1)],
            meta + "managed_successor_archive.zig": [
                ("testSecond", "]", 1, 1),
                ("testSecond", "]", 2, 1),
            ],
            meta + "managed_checkpoint_pending.zig": [
                ("testRefresh", "]", 1, 1),
                ("testRefresh", "]", 2, 1),
            ],
            server + "data/native_initial_fk_retirement.zig": [
                ("persistProvision", "BindingProof", 3, 1),
            ],
            server + "data/runtime.zig": [
                ("inspectStatementCopy", "Proof", 9, 1),
                ("receiveParentStep", "OwnerProof", 7, 1),
                ("receiveParentStep", "Frozen", 7, 2),
                ("receiveParentStep", "CopyProof", 9, 2),
                ("receiveParentStep", "Retirement", 8, 1),
                ("nativeFkInitialChildControl", "BindingProof", 3, 1),
                ("nativeCanceledRestoreDrainOperation", "Receipt", 5, 1),
                ("nativePrimaryRetirementDrainOperation", "Receipt", 5, 1),
                ("raftIndexRecoverControl", "grant", 4, 1),
                ("signCheckpointOffer", "signer", 6, 1),
                ("stageNativeReturnBundle", "Receipt", 4, 1),
                ("resolveCheckpointAuthority", ")", 2, 1),
                ("approveCheckpointActivation", ")", 2, 1),
                ("runManagedCheckpointProofRollout", ")", 2, 1),
                ("resolveManagedCohortPeer", ")", 2, 1),
                ("signedPublicationCollection", ")", 2, 1),
                ("signedPublicationCapture", ")", 2, 2),
                ("observeSignedReplicationStage", ")", 2, 1),
                ("observeSignedReplicationAck", ")", 2, 1),
                ("signedPublicationOutbox", ")", 2, 1),
                ("signedPublicationTerminal", ")", 2, 2),
                ("signedPublicationCapacity", ")", 2, 1),
                ("signedOrderedPublicationCapture", ")", 2, 2),
                ("register", "Request", 2, 1),
            ],
            meta + "consensus_proof_fixture.zig": [
                ("enrollment", "Request", 2, 1),
                ("hybridEnrollment", "proof.signWithReplacement", 4, 1),
            ],
            meta + "store_root_enrollment.zig": [
                ("sign", "self.signWithReplacement", 4, 1),
            ],
            server + "api/store_root_enrollment_http.zig": [
                ("encodePqReplacementAlloc", "proof.signWithReplacement", 4, 1),
            ],
            meta + "detached_proof.zig": [
                ("signRaw", "root", 2, 1),
            ],
            meta + "fk_initial_retirement_ack.zig": [
                ("testHybridRetirement", "SignedReceipt", 2, 1),
            ],
            meta + "fk_initial_retirement_auth.zig": [
                ("signHybrid", "fk_ack", 2, 1),
            ],
            meta + "fk_initial_retirement_wire.zig": [
                ("sign", "fk_page", 2, 1),
            ],
            meta + "managed_replica_cohort.zig": [
                ("sign", "cohort", 2, 1),
            ],
            meta + "managed_table_file.zig": [
                ("countersign", "install", 2, 1),
                ("fromOwner", "unsigned", 2, 1),
                ("offer", "offer", 2, 1),
                ("countersignRead", "read", 2, 1),
            ],
            meta + "native_primary_readiness.zig": [
                ("signProof", "Receipt", 5, 1),
                ("sign", "family", 2, 1),
            ],
            meta + "native_restore_acceptance.zig": [
                ("countersign", "restore", 2, 1),
            ],
            meta + "owner_root_attestation.zig": [
                ("signHybrid", "family", 2, 1),
            ],
            meta + "relational_index/publication.zig": [
                ("signOrdered", "proof", 2, 1),
                ("signPhysical", "proof", 2, 1),
                ("signOrderedDelivery", "proof", 2, 1),
                ("signRaftAudit", ")", 2, 1),
                ("receiptComponent", ")", 2, 1),
                ("fencedAck", ")", 2, 1),
            ],
            meta + "replication_initialization_attestation.zig": [
                ("signHybrid", "cdc", 2, 1),
            ],
            meta + "schema_validation/attestation.zig": [
                ("countersign", "proof", 2, 1),
                ("countersign", "family", 2, 1),
                ("signPinned", "proof", 2, 1),
                ("sign", "proof", 2, 2),
                ("signEvidence", "proof", 2, 1),
            ],
            meta + "schema_validation/bootstrap.zig": [
                ("sign", "proof", 2, 1),
                ("signQuePaxa", "proof", 2, 1),
            ],
            meta + "schema_validation/ledger.zig": [
                ("resign", "proof", 2, 1),
                ("bootstrapRequest", "CertifiedPreparation", 4, 1),
                ("bootstrapRequest", "SignedPreparation", 7, 2),
                ("parentRequest", "SignedSnapshotParent", 6, 1),
                ("preparation", "SignedPreparation", 7, 1),
                ("signed", "SignedNativeObservation", 3, 1),
                ("signed", "SignedRaftObservation", 3, 1),
            ],
            lifecycle + "boot_wire.zig": [
                ("countersignBoot", "boot", 2, 1),
            ],
            lifecycle + "recovery_store.zig": [
                ("testRetainedLossProof", "SignedBinding", 2, 1),
            ],
            lifecycle + "restore_terminal.zig": [
                ("testTerminalReopen", "SignedBinding", 2, 1),
            ],
            lifecycle + "target_images.zig": [
                ("testArchiveAcceptance", "proof", 2, 3),
            ],
            lifecycle + "unpublished_retirement.zig": [
                ("testRetainedCancellation", "SignedBinding", 2, 1),
            ],
            meta + "standalone_native_owner.zig": [
                ("signHybrid", "native_reporter", 2, 1),
            ],
            server + "vopr/production_cluster.zig": [
                ("enrollDataServer", "proof", 3, 1),
            ],
            meta + "service.zig": [
                ("deliver", "Ack", 5, 1),
                ("checkMetadataPublication", "Frozen", 7, 1),
                ("checkMetadataPublication", "Copy", 9, 2),
                ("checkMetadataPublication", "Retirement", 8, 1),
            ],
            meta + "storage/statement_seal.zig": [
                ("issue", "ConsensusProof", 4, 1),
            ],
            meta + "storage/apply_store.zig": [
                # Enroll a physical test root through the production hybrid path.
                ("enrollTestReporter", "proof", 3, 1),
                # Cold reissue across the last restored and first resumed page.
                ("qualifyPagedActivation", "Ack", 5, 1),
                ("checkStatementColdOpen", "OwnerProof", 7, 1),
                ("checkStatementColdOpen", "Ack", 5, 3),
                ("checkStatementColdOpen", "Frozen", 7, 2),
                ("checkStatementColdOpen", "Installed", 5, 2),
                ("checkStatementColdOpen", "Retirement", 8, 7),
                ("checkPublishedStatementDonor", "Frozen", 7, 1),
                ("checkPublishedStatementDonor", "Installed", 5, 1),
                ("exerciseNativeReturnCutover", "Request", 2, 1),
                # Signed loss, origin binding, enrollment, and a changed cut.
                # The repair fixture also signs the same cut with a different
                # ML-DSA enrollment to exercise live and archived admission.
                ("exerciseNativeReturnCutover", "ReadyReceipt", 4, 2),
                ("exerciseNativeReturnCutover", "Receipt", 4, 1),
                ("exerciseNativeSettlement", "SignedBinding", 2, 1),
                # The settlement fixture now enrolls through the same
                # hybrid request as the two native publication tests.
                ("exerciseNativeSettlement", "enrollment", 3, 1),
                ("signedImageInitializationForTest", "request", 1, 1),
                ("exerciseNativeSettlement", ")", 1, 1),
                ("exerciseNativeSettlement", "changed", 1, 1),
                ("exerciseManagedCheckpointArchive", "]", 1, 1),
                ("exerciseManagedCheckpointArchive", "]", 2, 1),
                # Archive fixture covers planning, installation and retired
                # membership tickets, including a separately enrolled root.
                ("exerciseManagedCheckpointArchive", ")", 2, 7),
                ("exerciseManagedCheckpointArchive", "ticket", 2, 1),
                ("exerciseManagedCheckpointArchive", "evidence", 3, 1),
                ("exerciseManagedCheckpointArchive", "bootstrap", 2, 1),
                ("exerciseManagedCheckpointArchive", "root", 2, 1),
                ("runManagedHiddenTableRecovery", "principal_authority", 6, 12),
                ("seedCheckpointCohortForTest", "proof", 3, 1),
                ("testInitialFkHiddenPlacement", "SignedPageRequest", 6, 2),
                ("testSchemaRootAdoption", "CertifiedPreparation", 4, 1),
                ("testSchemaRootAdoption", "SignedPreparation", 7, 1),
                ("testSchemaValidationProof", "CertifiedPreparation", 4, 1),
                ("testSchemaValidationProof", "SignedPreparation", 7, 4),
                ("testSchemaValidationProof", "SignedSnapshotParent", 6, 1),
                ("resignSchemaReceipt", "proof", 2, 1),
                ("testSchemaValidationProof", "proof", 2, 6),
                ("signClaimFixture", "proof", 2, 1),
                ("signClosureFixture", "proof", 2, 1),
                ("signConsumptionFixture", "proof", 2, 1),
                ("seedClaimFixtureAck", "proof", 2, 1),
                ("testNativeClaimDelivery", "proof", 2, 4),
                ("testIndexClaimActivation", "proof", 2, 1),
                ("testSourceCatalog", "proof", 2, 1),
                ("testRaftSourceAcceptance", "proof", 2, 2),
                ("testDurableSourceCompletion", "proof", 2, 3),
                ("testNativeCancellationWitness", "proof", 2, 1),
                ("testNativeCancellationWitness", "cleanup_proof", 2, 1),
                ("testNativeCancellationWitness", "current", 2, 1),
                ("testNativeInstallationAck", "proof", 2, 2),
                ("testNativeInstallationAck", "installation_proof", 2, 1),
                ("testNativeValidationAck", "proof", 2, 3),
                ("resignOwnerAck", "proof", 2, 1),
                ("runOwnerAcks", ")", 2, 1),
                ("runOwnerAcks", "Request", 2, 1),
                ("testInitialFkHiddenPlacement", "SignedReceipt", 2, 1),
                ("testInitialFkHiddenPlacement", "Request", 2, 1),
                ("runManagedHiddenTableRecovery", "Request", 2, 1),
                ("runManagedHiddenTableRecovery", "request_ticket", 2, 1),
            ],
            transport + "managed_cohort.zig": [
                ("requestCheckpointActivation", "authority", 3, 1),
                ("signRotationReadiness", "authority", 3, 1),
                ("signCheckpointOffer", "authority", 3, 1),
            ],
            server + "replication/handoff.zig": [
                ("signSource", "Receipt", 3, 1),
            ],
            server + "standalone/runtime.zig": [
                ("exerciseStandalonePolicyPublication", "authority", 6, 2),
                ("ensureNativeReporterVerifier", "proof", 3, 1),
            ],
            "antfly-embedded/src/sql/trigger_native_admission_test.zig": [
                ("sign", "authority", 5, 2),
                ("ownerAuthorityFixture", "DynamicSigner", None, 1),
                ("checkPreparationAuthority", "Signer", None, 1),
                ("checkStatementOnlyReceipt", "Signer", None, 1),
            ],
            "antfly-embedded/src/storage/db/relational/schema_change/schema_root_contract.zig": [
                ("signQualified", "pq", 2, 1),
            ],
            "antfly-embedded/src/storage/db/root_signing_identity.zig": [
                ("sign", "pair", 2, 1),
                ("signWithPublic", "codec", 3, 1),
            ],
            "antfly-embedded/src/system_catalog/security_labels.zig": [
                ("sign", "codec", 3, 1),
                ("approve", "Approval", 2, 1),
            ],
            "antfly-embedded/src/storage/db/row_policy_bundle.zig": [
                ("measureTenantPolicy", "role_authority", 6, 1),
            ],
            "antfly-embedded/src/storage/db/row_policy_schema_pair_test.zig": [
                ("token", "authority", 6, 1),
            ],
            "antfly-embedded/src/usermgr/user_manager.zig": [
                ("signManagedSqlGrant", "authority", 6, 1),
                ("signRowPolicyRolesImpl", "authority", 6, 1),
                ("signRowPolicySqlRolesAuthorized", "authority", 6, 1),
            ],
            server + "api/http_server.zig": [
                # Write admissions keep the original signing time with each proof.
                ("rowPolicyWriteAdmission", "provider", 7, 1),
                ("signRowPolicyPrincipalAt", "authority", 6, 1),
                ("signRowPolicyPrincipalAt", "row_policy_authority", 6, 1),
            ],
            server + "api/httpx_handler.zig": [
                ("internalReplicationSnapshotAttestation", "driver.proof", 3, 1),
            ],
            server + "api/native_point_client.zig": [
                ("restoreRead", "authority", 6, 1),
                ("writeToOwners", "authority", 6, 1),
            ],
            server + "api/replication_subscription_apply.zig": [
                ("makePageCommand", "signer.proof", 3, 1),
            ],
            server + "api/replication_subscription_capture.zig": [
                ("sealBootstrap", "signer.proof", 3, 1),
            ],
            server + "api/sql/execution/authorization_runtime.zig": [
                ("sign", "prior", 7, 2),
            ],
            server + "api/sql/execution/execution.zig": [
                ("partitionReadProof", "authority", 6, 1),
            ],
            server + "api/sql/execution/policy_integrity_reads.zig": [
                ("authorize", "provider", 7, 1),
            ],
            server
            + "api/sql/testing/lifecycle/sql_replication_catalog_integration_test.zig": [
                # Reject unassigned and stale work before signing the assigned cut.
                ("verifyRemoteSubscriptionSigner", "signer.proof", 3, 3),
            ],
            server + "data/fk_retirement_worker.zig": [
                ("fetch", "SignedPageRequest", 6, 1),
            ],
            server + "data/quepaxa_replica.zig": [
                ("signSuccessorReadiness", "ReadyReceipt", 4, 1),
            ],
            server + "data/quepaxa_table.zig": [
                ("attestSplitCutover", "Receipt", 6, 1),
            ],
            meta + "http_client.zig": [
                ("forwardSystemCatalogWithControl", "authority", 6, 1),
                ("prepareSchemaValidationGrant", "authority", 6, 1),
                ("readSystemCatalogObserved", "authority", 6, 1),
                ("submitQueryPopulationJob", "authority", 6, 1),
                ("submitScopeRetirementWithControl", "authority", 6, 1),
                ("submitTableRetirementWithControl", "authority", 6, 1),
            ],
            meta + "http_server.zig": [
                ("expectCatalogAdministrativeGrants", "authority", 6, 2),
            ],
            meta + "quepaxa_split_cutover.zig": [
                ("sign", "ConsensusProof", 4, 1),
            ],
            meta + "quepaxa_successor_plan.zig": [
                ("sign", "ConsensusProof", 4, 1),
            ],
            server + "replication/quepaxa_successor_client.zig": [
                ("execute", "authority", 6, 1),
            ],
            meta + "schema_validation/root_epoch.zig": [
                ("signQuePaxaReplay", "ConsensusProof", 4, 1),
            ],
            meta + "schema_validation/source_outbox.zig": [
                ("initForOwner", "SignedSnapshotParent", 6, 1),
            ],
            meta + "server.zig": [
                ("exerciseMetadataAdminListener", ")", 6, 1),
            ],
            transport + "managed_checkpoint_signer.zig": [
                ("signOffer", "self", 6, 1),
            ],
            transport + "managed_snapshot_peer.zig": [
                ("signCheckpoint", "owner", 6, 1),
            ],
            server + "data/storage/managed_checkpoint_transfer.zig": [
                ("issue", "ConsensusProof", 4, 1),
            ],
            server + "replication/return_readiness.zig": [
                ("sign", "ConsensusProof", 4, 1),
            ],
            server + "storage/backup_repository.zig": [
                ("attestPublication", "signer", 4, 1),
            ],
            server + "storage/hot_standby/db_integration_test.zig": [
                ("exerciseRowPolicyRestart", "row_policy_authority_mod", 6, 1),
            ],
        }
        for path, calls in adapters.items():
            for owner, receiver, arity, count in calls:
                expected[path, owner, receiver, arity] += count
        self.assertCountEqual(actual.elements(), expected.elements())

    def test_primitive_signer_inventory(self):
        # Test blocks are skipped. Pin out-of-line fixtures individually so
        # a new proof cannot bypass the root signer by naming a helper test*.
        observed = []
        pq = Counter()
        for path in ROOT.glob("*/src/**/*.zig"):
            for owner, kind in primitive_proof_operations(
                path.read_text(), signing=True
            ):
                if kind == "mldsa87":
                    # Count direct key access as well as raw signing calls.
                    # Struct fields and file-level aliases have no function owner.
                    pq[path.relative_to(ROOT).as_posix()] += 1
                    continue
                self.assertEqual(kind, "ed25519", (path, owner))
                package, _, relative = path.relative_to(ROOT).as_posix().split("/", 2)
                self.assertEqual(
                    package,
                    "antfly-embedded"
                    if relative.startswith("storage/db/")
                    else "antfly",
                )
                observed.append((relative, owner))
        self.assertEqual(
            pq,
            Counter(
                {
                    "antfly-embedded/src/common/mldsa87.zig": 1,
                    "antfly-embedded/src/system_catalog/selinux_linux.zig": 2,
                    "antfly-embedded/src/system_catalog/security_labels.zig": 2,
                    "antfly-embedded/src/storage/db/root_signing_identity.zig": 3,
                    "antfly/src/pgwire/selinux_bootstrap.zig": 1,
                    "antfly/src/pgwire/server.zig": 1,
                    # Fixture builders outside Zig test blocks.
                    "antfly/src/data/fk_retirement_worker.zig": 1,
                    "antfly/src/metadata/agent_authority_test.zig": 1,
                    "antfly/src/metadata/consensus_proof_fixture.zig": 1,
                    "antfly/src/metadata/fk_initial_retirement_ack.zig": 2,
                    "antfly/src/raft/transport/managed_cohort.zig": 1,
                    "antfly/src/api/relational_index/owner_execution.zig": 2,
                    "antfly/src/api/sql/testing/lifecycle/sql_replication_catalog_integration_test.zig": 1,
                    "antfly/src/api/sql/testing/lifecycle/sql_security_label_lifecycle_integration_test.zig": 1,
                    # Includes nativeReporterTestKey, gated by builtin.is_test.
                    "antfly/src/metadata/storage/apply_store.zig": 12,
                    "antfly/src/metadata/schema_validation/attestation.zig": 1,
                    "antfly/src/metadata/schema_validation/ledger.zig": 1,
                    "antfly/src/metadata/sql/relation_lifecycle/restore_terminal.zig": 2,
                    "antfly/src/metadata/sql/relation_lifecycle/unpublished_retirement.zig": 1,
                    "antfly/src/metadata/sql/relation_lifecycle/target_images.zig": 1,
                }
            ),
        )
        self.assertCountEqual(
            observed,
            [
                ("storage/db/root_signing_identity.zig", "sign"),
                ("storage/db/root_signing_identity.zig", "verifier"),
                # Fixture builders
                ("data_runtime_test_root.zig", "runQuePaxaRoutedRestart"),
                *[("data_runtime_test_root.zig", "run")] * 3,
                ("api/distributed_txn.zig", "boot"),
                ("api/distributed_txn.zig", "exerciseColdPublicationRecovery"),
                ("metadata/service.zig", "checkMetadataPublication"),
                ("metadata/storage/apply_store.zig", "seedStatementCover"),
                ("metadata/storage/apply_store.zig", "checkStatementColdOpen"),
                ("metadata/storage/apply_store.zig", "checkPublishedStatementDonor"),
                ("metadata/storage/statement_activation.zig", "signer"),
                ("api/relational_index/claim_delivery_test.zig", "splitDelivery"),
                ("api/sql/testing/relation_binding_test.zig", "init"),
                ("data/fk_retirement_worker.zig", "testWorker"),
                ("metadata/fk_initial_retirement_ack.zig", "testHybridRetirement"),
                ("metadata/query_population_job.zig", "testLostNative"),
                (
                    "metadata/relational_index/publication.zig",
                    "receiptComponent",
                ),
                ("metadata/relational_index/publication.zig", "fencedAck"),
                ("metadata/schema_validation/attestation.zig", "root"),
                ("metadata/schema_validation/ledger.zig", "root"),
                (
                    "metadata/sql/relation_lifecycle/recovery_store.zig",
                    "testRetainedLossProof",
                ),
                *[
                    (
                        "metadata/sql/relation_lifecycle/restore_terminal.zig",
                        "testTerminalReopen",
                    )
                ]
                * 2,
                (
                    "metadata/sql/relation_lifecycle/target_images.zig",
                    "testArchiveAcceptance",
                ),
                (
                    "metadata/sql/relation_lifecycle/unpublished_retirement.zig",
                    "testRetainedCancellation",
                ),
                ("metadata/storage/apply_store.zig", "runOwnerAcks"),
                ("metadata/storage/apply_store.zig", "testInitialFkHiddenPlacement"),
                ("metadata/storage/apply_store.zig", "expectReturnTargetPreflight"),
                ("metadata/storage/apply_store.zig", "exerciseNativeReturnCutover"),
                ("metadata/storage/apply_store.zig", "exerciseNativeSettlement"),
            ],
        )

    def test_primitive_verifier_inventory(self):
        # A new proof should use a registered family. Reviewing raw verifiers
        # independently of PQ calls also catches new classical-only paths.
        root = ROOT / "antfly/src"
        observed = [
            (path.relative_to(root).as_posix(), owner, kind)
            for path in root.rglob("*.zig")
            for owner, kind in primitive_proof_operations(path.read_text())
        ]
        self.assertCountEqual(
            observed,
            [
                ("api/relational_fk_generation_publication.zig", "validate", "root"),
                ("data/managed_row_log.zig", "verifyPinned", "root"),
                ("metadata/fk_initial_retirement_auth.zig", "verifyRoot", "root"),
                ("metadata/fk_initial_retirement_wire.zig", "verify", "root"),
                ("metadata/managed_replica_cohort.zig", "verify", "root"),
                ("metadata/managed_table_file.zig", "verifyEnrollment", "root"),
                ("metadata/managed_table_file.zig", "countersignRead", "root"),
                *[("metadata/managed_table_file.zig", "verify", "root")] * 2,
                ("metadata/native_primary_readiness.zig", "verifyEnrolled", "root"),
                ("metadata/owner_root_attestation.zig", "verify", "root"),
                ("metadata/detached_proof.zig", "verify", "root"),
                (
                    "metadata/replication_initialization_attestation.zig",
                    "verify",
                    "root",
                ),
                ("metadata/schema_validation/source_outbox.zig", "decode", "root"),
                ("metadata/sql/relation_lifecycle/attestation.zig", "verify", "root"),
                ("metadata/sql/relation_lifecycle/boot_wire.zig", "verify", "root"),
                ("metadata/standalone_native_owner.zig", "validate", "root"),
                ("metadata/store_root_attestation.zig", "verify", "root"),
                ("metadata/store_root_enrollment.zig", "validate", "root"),
                (
                    "raft/transport/managed_checkpoint_proof.zig",
                    "verifyActivation",
                    "root",
                ),
                *[
                    ("raft/transport/managed_cohort.zig", function, "root")
                    for function in (
                        "acceptOpen",
                        "acceptMembershipBarrier",
                        "requestMembershipBarrier",
                        "acceptCheckpointActivation",
                        "acceptRotationReadiness",
                        "requestRotationReadiness",
                        "acceptEnvelope",
                        "acceptRowActivation",
                        "establish",
                        "collectRowActivation",
                    )
                ],
                ("raft/transport/managed_snapshot_peer.zig", "verify", "root"),
                (
                    "storage/backup_manifest_attestation.zig",
                    "manifestVerifier",
                    "pq_verifier",
                ),
            ],
        )

    def test_embedded_primitive_verifier_inventory(self):
        root = ROOT / "antfly-embedded/src"
        observed = [
            (path.relative_to(root).as_posix(), owner, kind)
            for path in root.rglob("*.zig")
            for owner, kind in primitive_proof_operations(path.read_text())
        ]
        self.assertCountEqual(
            observed,
            [
                ("common/mldsa87.zig", "verify", "mldsa87"),
                ("common/mldsa87.zig", "verify", "pq_verifier"),
                ("storage/db/root_signing_identity.zig", "verify", "ed25519"),
                # The root identity exposes the codec as the pinned verifier's
                # primitive. Only the two standalone proof formats call it.
                ("storage/db/root_signing_identity.zig", None, "pq_codec"),
                ("system_catalog/security_labels.zig", "verify", "pq_codec"),
                (
                    "storage/db/relational/schema_change/schema_root_contract.zig",
                    "verifyCountersignature",
                    "pq_codec",
                ),
                (
                    "storage/db/relational/schema_change/schema_root_contract.zig",
                    "decode",
                    "pq_codec",
                ),
                (
                    "storage/db/relational/schema_change/schema_root_contract.zig",
                    "verifySignature",
                    "ed25519",
                ),
            ],
        )

    def test_relative_root_verifiers_and_typed_aliases(self):
        source = """
            const root: type = @import("../../root_signing_identity.zig");
            const Ed: type = std.crypto.sign.Ed25519;
            fn accept() !void {
                try root.verify(key, payload, sig);
                try @import("root_signing_identity.zig").verify(key, payload, sig);
                try @import("unrelated.zig").verify(payload);
                try Ed.Signature.fromBytes(sig).verify(payload, key);
            }
        """
        self.assertEqual(
            list(primitive_proof_operations(source)),
            [
                ("accept", "root"),
                ("accept", "root"),
                ("accept", "ed25519"),
            ],
        )

    def test_classical_verifier_aliases_and_test_blocks(self):
        source = """
            const root = keys;
            const keys = @import("sources").storage_db_root_signing_identity;
            const ed = std.crypto.sign.Ed25519;
            test "fixture" { try root.verify(key, payload, signature); }
            fn accept() !void {
                const check = root.verify;
                try ed.Signature.fromBytes(sig).verify(message, key);
                try local.storage_db_root_signing_identity.verify(key, payload, sig);
                try unrelated.verify(payload);
            }
        """
        self.assertEqual(
            list(primitive_proof_operations(source)),
            [("accept", "root"), ("accept", "ed25519"), ("accept", "root")],
        )

    def test_pq_verification_adapters_count_static_aliases_and_local_calls(self):
        source = """
            const codec: type = @import("../common/mldsa87.zig");
            const alias = codec;
            fn accept() error{Rejected}!void {
                const inner = struct {
                    fn nested() !void { try alias.PqVerifier.verify(ctx, message, sig); }
                };
                const check = @field(alias, "verify");
                try @import("mldsa87.zig").verify(key, message, domain, sig);
                try verifyPq(key, message, domain, sig);
                const legacy = verifyRetainedClassical;
                const previous = @field(request, "verifyReporterAtActivation");
            }
            pub const verifyPq = codec.verify;
            fn verifyRetainedClassical() void {}
            test "fixture" { try alias.verify(key, message, domain, sig); }
        """
        self.assertEqual(
            list(primitive_proof_operations(source)),
            [
                ("nested", "pq_verifier"),
                ("accept", "pq_codec"),
                ("accept", "pq_codec"),
                (None, "pq_codec"),
            ],
        )
        self.assertEqual(
            list(raw_proof_operations(source)),
            [
                "verifyPq",
                "verifyRetainedClassical:accept",
                "verifyReporterAtActivation:accept",
            ],
        )

    def test_context_free_pq_verifiers_require_review(self):
        source = """
            const pq = keys;
            const keys = @import("std").crypto.sign.mldsa.MLDSA87;
            const size = pq.Signature.encoded_length;
            test "fixture" { _ = pq.Signature.fromBytes(sig); }
            fn accept() !void {
                const Codec = signing.PqVerifier;
                _ = Codec.init;
                const Sig = pq.Signature;
                try Sig.fromBytes(sig).verify(message, key);
                const other = std.crypto.sign.mldsa.MLDSA65;
                try other.Signature.fromBytes(sig).verify(message, key);
                const decode = std.crypto.sign.mldsa.MLDSA44.Signature.fromBytes;
            }
        """
        self.assertEqual(
            list(primitive_proof_operations(source)),
            [
                ("accept", "pq_verifier"),
                ("accept", "mldsa87"),
                ("accept", "mldsa65"),
                ("accept", "mldsa44"),
            ],
        )

    def test_embedded_pq_primitives_stay_in_shared_codec(self):
        root = ROOT / "antfly-embedded/src"
        direct = []
        for path in root.rglob("*.zig"):
            name = path.relative_to(root).as_posix()
            source = path.read_text()
            direct.extend((name, op) for op in raw_proof_operations(source))
            if "MLDSA" in source or "PqVerifier" in source:
                direct.extend(
                    (name, kind)
                    for _, kind in primitive_proof_operations(source)
                    if kind.startswith("mldsa") or kind == "pq_verifier"
                )
        schema = "storage/db/relational/schema_change/schema_root_contract.zig"
        self.assertCountEqual(
            direct,
            [
                ("storage/db/root_signing_identity.zig", "signWithPublic"),
                ("storage/db/root_signing_identity.zig", "verifyPq"),
                ("storage/db/root_signing_identity.zig", "decodeSignature:<module>"),
                ("storage/db/root_audit_checkpoint_io.zig", "signWithPublic"),
                ("storage/db/root_audit_checkpoint_io.zig", "verifyPinnedPq"),
                (schema, "domain"),
                (schema, "decodeSignature:verifyCountersignature"),
                (schema, "decodeSignature:encode"),
                ("common/mldsa87.zig", "signWithContext"),
                ("common/mldsa87.zig", "verifyWithContext"),
                ("common/mldsa87.zig", "mldsa87"),
                ("common/mldsa87.zig", "pq_verifier"),
            ],
        )

    def test_schema_images_bind_both_signatures_to_the_enrolled_root(self):
        schema = ROOT / "antfly-embedded/src/storage/db/relational/schema_change"
        wire = (schema / "schema_root_contract.zig").read_text()
        self.assertIn(
            '"antfly/schema-validation-qualified-root-image/mldsa87/v2"', wire
        )
        signer = function_flow(wire, "signQualified")
        self.assertLess(
            signer.index("pq.sign(&digest,image_context)"),
            signer.index("root.sign(&commitment(digest,&encoded))"),
        )
        frame = function_flow(wire, "decode")
        self.assertNotIn("decodeHistorical", wire)
        self.assertNotIn("historical_magic", wire)
        self.assertNotIn("qualified-root-image/v1", wire)
        self.assertIn(
            "elsereturnerror.InvalidSchemaValidationJob",
            function_flow(wire, "signatureDigest"),
        )
        for operation in (
            "verifySignature(public_key,&commitment(",
            "codec.verify(public,&digest,image_context,raw)",
        ):
            self.assertLess(
                frame.index(operation),
                frame.index("record_reader.parseFromSlice(Facts,"),
            )
        self.assertIn(
            "value.verifyCountersignature(pq_publicorelsereturnerror.InvalidSchemaValidationJob)",
            function_flow(wire, "requireFor"),
        )
        producer = (schema / "schema_root_evidence.zig").read_text()
        self.assertIn(
            "tryresult.signQualified(opened.root,&pq)", function_flow(producer, "seal")
        )
        self.assertNotIn("decodeHistorical", producer)
        self.assertIn(
            "tryEvidence.decode(opened.alloc,previous,opened.root.public_key,&trypq.verifier());",
            function_flow(producer, "seal"),
        )
        metadata = ROOT / "antfly/src/metadata"
        apply = (metadata / "storage/apply_store.zig").read_text()
        owner = apply.split("const SchemaValidationOwnerReadContext = struct {", 1)[1]
        permission = function_flow(owner, "authorize")
        self.assertLess(
            permission.index("schema_validation.readRetainedPreparation("),
            permission.index("if(self.witness)"),
        )
        preparation = function_flow(
            (metadata / "schema_validation/ledger.zig").read_text(),
            "readRetainedPreparation",
        )
        self.assertLess(
            preparation.index("preparation.verifyFor("),
            preparation.index("verifyPointCountersignature("),
        )
        live = function_flow(apply, "verifySchemaValidationObservationTxnMode")
        self.assertNotIn("mode!=.retained", live)
        self.assertNotIn("evidence.schema_validation_mldsa87!=null", live)
        self.assertLess(
            live.index("constpublic=tryself.requireRootCountersignatureTxn("),
            live.index("image.verifyCountersignature(public)"),
        )
        historical = function_flow(
            (metadata / "schema_validation/retained.zig").read_text(), "verifyReceipt"
        )
        self.assertIn(
            "if(image.image_mldsa87==nullorimage.value.signing_root!=receipt.proof.identity.root_incarnation)",
            historical,
        )
        self.assertLess(
            historical.index("hybrid.retainedRootVerifier("),
            historical.index("image.verifyCountersignature(public)"),
        )

    def test_local_audits_authenticate_before_parsing(self):
        base = ROOT / "antfly-embedded/src/storage/db"
        shared = (base / "root_audit_checkpoint_io.zig").read_text()
        self.assertIn(
            "trysigning.verifyPinnedPq(pin_id,public,&hash(bytes[0..body]),self.context(),signature);",
            function_flow(shared, "authenticate"),
        )
        self.assertNotIn("preparePqIdentity", shared)
        for kind, file in (
            ("index", "indexes/audit_checkpoint.zig"),
            ("schema", "schema_change/schema_audit_checkpoint.zig"),
        ):
            source = (base / "relational" / file).read_text()
            self.assertIn(
                f"const progress_proof: checkpoints.Progress = .{kind};", source
            )
            self.assertIn(
                "trycheckpoints.Progress.pin(&opened)", function_flow(source, "open")
            )
            self.assertIn("tryprogress_proof.seal(", function_flow(source, "encode"))
            decode = function_flow(source, "decode")
            self.assertLess(
                decode.index("progress_proof.authenticate("),
                decode.index("record_reader.parseFromSlice(Header,"),
            )

    def test_shared_proof_inventory_includes_new_entry_points(self):
        reviewed = {
            "tools/export.zig",
            "pkg/antfly/worker.zig",
            "lib/other/root.zig",
            "lib/other/src/proof.zig",
            "pkg/extra/src/proof.zig",
            "new_backend/main.zig",
        }
        separate = {
            "pkg/antfly/src/server.zig",
            "pkg/antfly-embedded/src/main.zig",
            "pkg/extra/.zig-cache/generated.zig",
            "zig-out/generated.zig",
            "zig-pkg/vendor/src/proof.zig",
        }
        with tempfile.TemporaryDirectory() as temp:
            zig = Path(temp)
            for name in reviewed | separate:
                path = zig / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.touch()
            self.assertCountEqual(
                (p.relative_to(zig).as_posix() for p in shared_proof_sources(zig)),
                reviewed,
            )

    def test_shared_libraries_keep_proof_operations_in_the_server_codecs(self):
        # A consensus or storage adapter can move into zig/lib or another
        # package. Keep its proof operations subject to the same review.
        observed = []
        zig = ROOT.parent
        for path in shared_proof_sources(zig):
            relative = path.relative_to(zig)
            name = relative.as_posix()
            source = path.read_text()
            observed.extend((name, None, op) for op in raw_proof_operations(source))
            observed.extend(
                (name, owner, kind)
                for owner, kind in primitive_proof_operations(source)
            )
            # The existing primitive signer inventory covers pkg/*/src.
            parts = relative.parts
            if len(parts) >= 4 and parts[0] == "pkg" and parts[2] == "src":
                continue
            observed.extend(
                (name, owner, f"sign:{receiver}/{arity}")
                for owner, receiver, arity in root_signing_calls(source)
            )
            observed.extend(
                (name, owner, "sign:" + kind)
                for owner, kind in primitive_proof_operations(source, signing=True)
            )
        fixture = "bench/consensus/metadata_replication_test.zig"
        boot = function_flow((zig / fixture).read_text(), "runSigned")
        self.assertIn(
            "}).sign(physical_root);tryboot_claim.countersignBoot(&root_pq);", boot
        )
        # The out-of-line fixture submits the released enrollment only to
        # exercise refusal. A fresh boot must use the paired authority.
        self.assertEqual(boot.count("legacy_enrollment"), 2)
        self.assertIn(
            "expectError(error.InvalidStoreRootEnrollment,"
            "client.forwardSystemCatalog(leader_uri,.{.store_root_enroll=legacy_enrollment}",
            boot,
        )
        # TLS authenticates transport certificates independently of durable
        # proofs. Pin its two ephemeral key-exchange fields independently.
        client = "lib/httpx/src/tls/client_compat.zig"
        client_source = (zig / client).read_text()
        for curve, scheme in (
            ("secp256r1", "EcdsaP256Sha256"),
            ("secp384r1", "EcdsaP384Sha384"),
        ):
            self.assertIn(
                f"{curve}_kp: crypto.sign.ecdsa.{scheme}.KeyPair,", client_source
            )
        # The call inventory sees any receiver named "math". Keep the two
        # reviewed scalar signs bound to the actual standard library call
        # in their original owners, without exempting the receiver globally.
        numeric_signs = (
            ("lib/tile/src/vmath.zig", "erfF64", "x"),
            ("lib/tile/src/q8_1_quantize.zig", "roundHalfAwayCorrection", "v"),
        )
        for path, owner, argument in numeric_signs:
            source = (zig / path).read_text()
            self.assertIn('const std = @import("std");', source)
            self.assertIn(f"std.math.sign({argument})", function_flow(source, owner))
        tls = "lib/httpx/src/tls/certificate_compat.zig"
        self.assertCountEqual(
            observed,
            [
                (fixture, "runSigned", "sign:ed25519"),
                (fixture, "runSigned", "sign:Enrollment/2"),
                (fixture, "runSigned", "sign:)/1"),
                (fixture, "runSigned", "sign:SignedPage/6"),
                (fixture, "runSigned", "sign:SignedPage/6"),
                (fixture, "runSigned", "sign:SignedPage/6"),
                (tls, "verifyMldsa87", "mldsa87"),
                (tls, "verifyEd25519", "ed25519"),
                (client, None, "sign:ecdsa"),
                (client, None, "sign:ecdsa"),
                # Conditional cursors use a scoped HMAC.
                ("lib/objectstore/src/conditional_root.zig", "observe", "sign:self/1"),
                ("lib/objectstore/src/conditional_root.zig", "replace", "sign:self/1"),
                *((path, owner, "sign:math/1") for path, owner, _ in numeric_signs),
            ],
        )

    def test_new_server_proofs_use_shared_codecs(self):
        root = ROOT / "antfly/src"
        direct = []
        for path in root.rglob("*.zig"):
            name = path.relative_to(root).as_posix()
            direct.extend((name, op) for op in raw_proof_operations(path.read_text()))
        framework = "metadata/detached_proof.zig"
        fk = "metadata/fk_initial_retirement_ack.zig"
        store = "metadata/storage/apply_store.zig"
        sql = "metadata/sql/relation_lifecycle/"
        raft = "raft/transport/"
        self.assertCountEqual(
            direct,
            [
                # A new family extends the domain table. New primitive calls
                # inside the shared codec itself also need review.
                (framework, "domain"),
                (framework, "verifyPq"),
                (framework, "verifyPinnedPq"),
                (framework, "signWithPublic"),
                (framework, "signWithVerifier:sign"),
                (framework, "signRaw:sign"),
                (framework, "verifyRaw:verify"),
                (framework, "decodeSignature:<module>"),
                (framework, "decodeSignature:validateSignatureEncoding"),
                (framework, "decodeSignature:verify"),
                # The codec, enrollment and outbox sign and carry the public
                # verifier. The consuming path must confirm its enrollment.
                ("metadata/hybrid_proof.zig", "signWithVerifier:sign"),
                ("metadata/hybrid_proof.zig", "verifyRaw:verify"),
                (
                    "metadata/store_root_enrollment.zig",
                    "signWithVerifier:signWithReplacement",
                ),
                (
                    "metadata/schema_validation/source_outbox.zig",
                    "signWithVerifier:save",
                ),
                # SQL persists binary signatures. Native restore validates
                # staging syntax before admission verifies the transcript.
                (sql + "attestation.zig", "signRaw:signHybrid"),
                (sql + "attestation.zig", "verifyRaw:verifyPq"),
                (
                    sql + "boot_wire.zig",
                    "decodeSignature:decodeDetachedBindingSignature",
                ),
                ("metadata/native_restore_acceptance.zig", "decodeSignature:decode"),
                ("metadata/native_restore_acceptance.zig", "verifyRaw:verifyPq"),
                # Statement seals pack newly issued evidence for bounded pages.
                ("metadata/storage/statement_seal.zig", "decodeSignature:issue"),
                (
                    "data/native_initial_fk_retirement.zig",
                    "decodeSignature:readProvision",
                ),
                ("data/managed_row_log.zig", "signRaw:countersign"),
                (raft + "managed_checkpoint_signer.zig", "signRaw:sign"),
                (raft + "managed_cohort.zig", "signRaw:signPeerProof"),
                (
                    "metadata/agent_authority_test.zig",
                    "signRaw:exerciseRaftAgentAuthority",
                ),
                (fk, "verifyRetainedClassical:validate"),
                (fk, "verifyRetainedClassical:testHybridRetirement"),
                (store, "verifyReporterAtActivation:checkStandaloneNativeOwnerTxn"),
                (store, "verifyReporterAtActivation:validateNativeRestartSnapshot"),
            ],
        )

    def test_managed_membership_barrier_requires_both_enrolled_peers(self):
        root = ROOT / "antfly/src/raft/transport"
        link = (root / "managed_cohort.zig").read_text()
        admission = function_flow(link, "requireMembershipBarrier")
        self.assertIn("if(!self.membership_only)", admission)
        self.assertIn("!std.meta.eql(request.operation,route.operation)", admission)
        accept = function_flow(link, "acceptMembershipBarrier")
        request = function_flow(link, "requestMembershipBarrier")
        for body, incoming, outgoing, publication in (
            (accept, "request", "response", "tryreceive("),
            (request, "response", "request", "activation_proof.Approval.decode("),
        ):
            self.assertIn("self.requireMembershipBarrier(", body)
            self.assertIn(f"signPeerProof(peer,.membership_barrier_{outgoing},", body)
            verify = body.index(f"verifyPeerProof(peer,.membership_barrier_{incoming},")
            self.assertLess(body.index("signing.verify("), verify)
            self.assertLess(verify, body.index(publication))

    def test_all_checkpoint_approvals_use_the_enrolled_voter_and_cut(self):
        src = ROOT / "antfly/src"
        for driver, route, cut in (
            ("metadata/managed_checkpoint_successor", "acknowledge", "self.barrier"),
            ("data/managed_replica", "approveSuccessor", "decision.cut"),
            ("data/runtime", "approveCheckpointActivation", "cut"),
        ):
            body = function_flow((src / f"{driver}.zig").read_text(), route)
            self.assertEqual(body.count(".Approval.issue("), 1)
            self.assertIn(f",voter,{cut},&", body)
            self.assertNotIn(".raft_checkpoint_policy_activation", body)
        activation = (
            src / "raft/transport/managed_checkpoint_activation.zig"
        ).read_text()
        issue = function_flow(activation, "issue")
        checks = (
            "root.root_incarnation!=voter.physical_root",
            "root.public_key,voter.classical_key",
            "tryvoter.message(cut)",
            "voter.pq_key_id,&message,.raft_checkpoint_policy_activation",
            "tryroot.sign(&message)",
            ".pq=pq",
        )
        offsets = [issue.index(check) for check in checks]
        self.assertEqual(offsets, sorted(offsets))

    def test_private_membership_revalidates_catalog_and_wal_before_use(self):
        src = ROOT / "antfly/src"
        driver = (src / "data/managed_membership_round.zig").read_text()
        update = function_flow(driver, "update")
        for check in (
            "tryrequireMounted(mount,&self.prepared)",
            "trylive.validate()",
            "live.catalog_revision<self.prepared.catalog_revision",
            "reporter!=self.local_reporter",
            "if(voter.reporter!=reporter)self.round.reset()",
        ):
            self.assertIn(check, update)
        # The response can race a catalog update, leader transfer or new
        # applied position. Recheck the live cut after the remote wait.
        for name, steps in (
            (
                "drive",
                (
                    "tryself.observe(mount)",
                    "tryself.update(mount,&live)",
                    "tryself.round.advancePrepared(",
                    "trymount.link.requestMembershipBarrier(",
                    "tryself.observe(mount)",
                    "tryself.update(mount,&after)",
                    "tryself.prepared.pendingBarrier(",
                    "!std.meta.eql(barrier,request.barrier)",
                    "tryself.round.accept(",
                ),
            ),
            (
                "respond",
                (
                    "tryself.observe(mount)",
                    "tryself.update(mount,&live)",
                    "returnacknowledgePrepared(",
                ),
            ),
            (
                "acknowledgePrepared",
                (
                    "tryrequireMounted(",
                    "tryrequest.acknowledge(",
                    "trymount.requireCurrent()",
                    "returnapproval",
                ),
            ),
            (
                "advancePrepared",
                (
                    "tryrequireMounted(",
                    "tryprepared.observe(",
                    "tryprepared.pendingBarrier(",
                    "trymount.requireCurrent()",
                    "tryhost.proposeManagedMembership(replica,prepared,self.verified())",
                ),
            ),
        ):
            with self.subTest(name=name):
                flow = function_flow(driver, name)
                offset = 0
                for step in steps:
                    offset = flow.index(step, offset) + len(step)
        host = (src / "raft/host.zig").read_text()
        proposal = function_flow(host, "proposeManagedMembership")
        self.assertIn("self.controlled_cohort!=replica", proposal)
        self.assertLess(
            proposal.index("tryslot.beginProposal("),
            proposal.index("self.runtime_host.proposeConfChangeV2("),
        )

    def test_status_source_keeps_checkpoint_dispatch_on_the_authorized_path(self):
        api = ROOT / "antfly/src/api"
        source = (api / "status_source.zig").read_text()
        checkpoint = function_flow(source, "changeManagedCheckpoint")
        self.assertIn(
            "returncheckpoint_control.submit(self,alloc,context,command);", checkpoint
        )
        self.assertNotIn(".vtable.", checkpoint)
        # Both the pinned checkpoint request and any retry must pass through
        # the same command fence and delegated identity as other requests.
        dispatch = function_flow(source, "systemCatalog")
        fence = dispatch.index("unbound.requireCommandFence(context.sql_command_fence)")
        authorize = dispatch.index("tryinput.authorizeDelegation(context);")
        inherit = dispatch.index("varobserved_context=context;")
        submit = dispatch.index("self.rawSystemCatalog(alloc,observed_context,input)")
        self.assertLess(fence, authorize)
        self.assertLess(authorize, inherit)
        self.assertLess(inherit, submit)

    def test_checkpoint_operator_cannot_submit_voter_material(self):
        src = ROOT / "antfly/src"
        endpoint = function_flow(
            (src / "api/httpx_handler.zig").read_text(), "changeManagedCheckpoint"
        )
        client = (src / "metadata/managed_checkpoint_client.zig").read_text()
        for flow, steps in (
            (
                endpoint,
                (
                    "self.authorizeRequest(",
                    "http_server_mod.permissionsAllow(admitted.permissions,",
                    "ctx.body()",
                    "body.len>change.max_command_bytes",
                    "context.setting_admin=true",
                    "control.submitOperator(",
                ),
            ),
            (
                function_flow(client, "submitOperator"),
                (
                    "if(!context.setting_admin)",
                    "trychange.decode(",
                    ".install,.approve=>returnerror.Forbidden",
                    "!std.mem.eql(u8,self.original,encoded)",
                    "returnsubmitPinned(",
                    ".pin=Request.requireSame",
                ),
            ),
            (
                function_flow(client, "submitPinned"),
                (
                    "tryexpectedReference(",
                    "trybinding.pin(",
                    "binding.dispatched.*=true",
                    "source.systemCatalog(",
                    "requireObserved(",
                ),
            ),
        ):
            offset = 0
            for step in steps:
                offset = flow.index(step, offset) + len(step)
        self.assertNotIn(".systemCatalog(", endpoint)
        self.assertNotIn(".change_managed_checkpoint", endpoint)

    def test_checkpoint_voter_recovery_requires_the_original_signed_slot(self):
        src = ROOT / "antfly/src"
        client = (src / "metadata/managed_checkpoint_client.zig").read_text()
        resolve = function_flow(client, "observeOwnerWrite")
        self.assertIn("submit(source,a,context,&.{.inspect=", resolve)
        self.assertIn("std.meta.eql(read.live.?,live)", resolve)
        self.assertIn("std.meta.eql(receipt.recipient,expected)", resolve)
        self.assertIn("std.meta.eql(receipt.evidence_sha256,digest)", resolve)
        self.assertIn("tryrequireObserved(result,ref,command,digest)", resolve)
        self.assertNotIn(".systemCatalog(", resolve)
        runtime = (src / "data/runtime.zig").read_text()
        write = function_flow(runtime, "recordManagedSuccessor")
        self.assertIn("error.MetadataMutationOutcomeUnknown=>", write)
        self.assertIn(".observeOwnerWrite(", write)
        self.assertEqual(write.count(".changeManagedCheckpoint("), 1)

    def test_renewed_installations_keep_historical_proof_and_rotation_checks(self):
        src = ROOT / "antfly/src"
        files = (src / "metadata/managed_table_file.zig").read_text()
        check = function_flow(files, "requireRetainedInstallation")
        self.assertIn("tryold.verifyEnrollment(public)", check)
        self.assertIn("trycurrent.verifyEnrollment(public)", check)
        self.assertIn("tryself.requireSnapshotRetainsRotation(prior.*)", check)
        for path, name in (
            ("metadata/managed_successor_archive.zig", "requireOriginal"),
            ("metadata/managed_successor_archive.zig", "requireArchivedFile"),
            ("metadata/managed_checkpoint_handoff.zig", "open"),
            ("data/managed_replica.zig", "requirePublished"),
        ):
            with self.subTest(path=path, name=name):
                flow = function_flow((src / path).read_text(), name)
                self.assertIn(".requireRetainedInstallation(", flow)

    def test_collect_recovery_requires_the_stored_ballot_and_pinned_command(self):
        root = ROOT / "antfly/src/metadata"
        owner = (root / "storage/apply_store.zig").read_text()
        prepare = function_flow(owner, "prepareCheckpointChangeTxn")
        self.assertIn("checkpoint_assignment.initialWrapping(authority)", prepare)
        self.assertIn(".commit_index=if(command==.inspect)appliedelse", prepare)
        stored = (root / "managed_checkpoint_pending.zig").read_text()
        inspect = function_flow(stored, "inspectCollected")
        replay = function_flow(stored, "load")
        for check in (
            "archive.inheritedWrapping(",
            "files.pendingOperation(",
            "decision.validate(",
            "decision.verifyApproval(",
        ):
            self.assertIn(check, replay)
        journal = (root / "managed_checkpoint_plan.zig").read_text()
        confirm = function_flow(journal, "confirmCollected")
        for flow, steps in (
            (
                inspect,
                (
                    "load(a,a,reader,bounds,ref.data_group,initial_wrapping)",
                    "!std.meta.eql(state.ref,ref)",
                    ".ballot=saved.ballot",
                    "change.Progress.commandDigest(encoded)",
                ),
            ),
            (
                confirm,
                (
                    "state.preview().pending_command",
                    "context.ensureActive()",
                    "session.check()",
                    ".inspect=.{.ref=state.ref,.collected=true}",
                    "observed.collected_sha256",
                    "!std.meta.eql(digest,pending)",
                    ".decision.requireRetry(",
                    "state.recordReceipt(observed,digest)",
                    "session.save()",
                ),
            ),
        ):
            offset = 0
            for step in steps:
                offset = flow.index(step, offset) + len(step)
        self.assertNotIn("state.confirm(", confirm)

    def test_checkpoint_owner_only_accepts_scoped_authenticated_local_actions(self):
        src = ROOT / "antfly/src"
        api = (src / "api/httpx_handler.zig").read_text()
        runtime = (src / "data/runtime.zig").read_text()
        protocol = (src / "data/managed_checkpoint_owner.zig").read_text()
        for source, method, sequence in (
            (
                api,
                "managedCheckpointOwner",
                (
                    "self.authorizeRequest(",
                    "http_server_mod.permissionsAllow(admitted.permissions,",
                    "ctx.body()",
                    "wire.checkpointOwnerObject(",
                    "context.setting_admin=true",
                    "owner.call_fn(",
                ),
            ),
            (
                protocol.split("pub const CallBudget = struct", 1)[1],
                "init",
                (
                    "if(!request.setting_admin)returnerror.Forbidden;",
                    "if(shutdown.load(.acquire))returnerror.ReadUnavailable;",
                    "tryrequest.platformDeadline()",
                    "bounded.deadline_ns=@min(",
                ),
            ),
            (
                runtime,
                "callManagedCheckpointOwner",
                (
                    "CheckpointOwner.CallBudget.init(request,&self.background_jobs_shutdown)",
                    "constcontext=budget.context()",
                    "CheckpointOwner.Request.parse(",
                    "self.checkpoint_owner_mutex.tryLock()",
                    "!self.store_registration_confirmed",
                    "self.runCheckpointOwnerStep(scratch,step,context)",
                ),
            ),
            (
                runtime,
                "readManagedReplacement",
                (
                    "!self.store_registration_confirmed",
                    "self.status_source.changeManagedCheckpoint(a,context,",
                    ".inspect=.{.ref=ref}",
                    "current.liveorelseerror.CheckpointActivationChanged",
                ),
            ),
            (
                runtime,
                "checkpointOwnerFor",
                (
                    "node.managedRaftBootstrapRequest(",
                    "self.countersignReplacementTicket(",
                    "assigned.query(",
                    "assigned.open(",
                    "state.floor().require(",
                    "Chain.loadAssigned(",
                    ".reserve(",
                    "self.checkpoint_owners.putNoClobber(",
                ),
            ),
            (
                runtime,
                "runCheckpointOwnerStep",
                (
                    "self.checkpointOwnerFor(",
                    "self.readManagedReplacement(a,ref,context)",
                    "if(live.catalog_revision<state.revision)",
                    "live.refresh(",
                    "state.floor().require(",
                    "state.successorSlot()",
                    "self.checkpointOwnerReceipts(",
                    "decision.validate(",
                    "self.approveManagedSuccessor(",
                ),
            ),
            (
                runtime,
                "finishCheckpointOwner",
                (
                    ".observed_archive=completed.archive",
                    "completed.archive.require(",
                    "decision.requireRetry(",
                    "ReplacementProof.commitment(",
                    "signing.loadPublic(",
                    "signing.loadPqIdentity(",
                    "member.verifyPq(",
                    "CheckpointOwner.Snapshot.resolve(",
                    "self.closeCheckpointOwner(",
                    "CheckpointDonor.cleanupSources(",
                    "CheckpointDonor.cleanup(",
                ),
            ),
            (
                runtime,
                "requirePublishedFloor",
                (
                    "publication.floor.observedorelsereturnerror.CheckpointProofDowngrade",
                    "!std.meta.eql(pin.published,active)",
                    "tryticket.verifiedCohort(",
                    ".include_transfer_binding=true",
                    "trylive.value.requireCurrent(self.alloc,plan,request.reporter,peer);",
                    "live.value.policy.policy_revisionorelsereturnerror.CheckpointProofDowngrade",
                    "trypublication.floor.retained.observe(revision);",
                    "revision!=active.revisionor!std.meta.eql(live.value.policy.cohort,active.cohort)",
                ),
            ),
        ):
            flow = function_flow(source, method)
            offset = 0
            for token in sequence:
                with self.subTest(method=method, token=token):
                    self.assertIn(token, flow[offset:])
                    offset = flow.index(token, offset) + len(token)
        public = protocol.split("pub const Action =", 1)[1].split(
            "pub const State =", 1
        )[0]
        for private in (
            "operator_secret",
            "keyring_path",
            "projection_path",
            "primary_path",
            "change.Command",
            "successor.Replacement",
            "activation.Approval",
        ):
            self.assertNotIn(private, public)

    def test_checkpoint_publication_reauthenticates_the_current_voter_roster(self):
        metadata = ROOT / "antfly/src/metadata"
        store = (metadata / "storage/apply_store.zig").read_text()
        admit = function_flow(store, "applyManagedCheckpointRolloutTxn")
        self.assertIn("CheckpointPins.forCommand(&command)", admit)
        self.assertIn(".publication_keys=roster.publication_keys", admit)
        admission = store.split("const CheckpointPins = union", 1)[1]
        self.assertIn(".publish=>.publish", function_flow(admission, "forCommand"))
        self.assertIn(
            "if(pins==.publish)trya.alloc(StoreRootSigning.PqPublicKey,voters.len)",
            function_flow(store, "checkpointVotersTxn"),
        )
        self.assertIn(
            "if(retained_keys)|keys|keys[i]=public.*;",
            function_flow(store, "checkpointVotersTxn"),
        )
        rollout = (metadata / "managed_checkpoint_rollout.zig").read_text()
        stored = rollout.split("const StoredReceipt = struct", 1)[1]
        self.assertIn(
            "returnactivation.verify(cut,voter,public,&proof)",
            function_flow(stored, "verify"),
        )
        publish = function_flow(rollout, "apply").split(".publish=>{", 1)[1]
        operations = [
            "current.publication_keys.len!=current.voters.len",
            "for(current.voters,current.publication_keys,verified)",
            "trystored.verify(cut,voter,key_pin)",
            "tryactivation.requireAll(cut,current.voters,verified)",
            "trytxn.put(floor_key,",
        ]
        indices = [publish.index(op) for op in operations]
        self.assertEqual(indices, sorted(indices))

    def test_raft_checkpoint_routes_and_approvals_share_enrollment(self):
        root = ROOT / "antfly/src/raft/transport"
        activation = (root / "managed_checkpoint_activation.zig").read_text()
        codec = (root / "managed_checkpoint_proof.zig").read_text()
        accept = function_flow(activation, "verify")
        self.assertLess(
            accept.index("tryproof.verifyActivation("), accept.index("return.{")
        )
        approval = function_flow(codec, "verifyActivation")
        self.assertIn(
            "tryroot_signing.verify(classical_key,message,classical_signature);",
            approval,
        )
        self.assertIn(
            "tryverifyEnrolled(expected,public,message,.raft_checkpoint_policy_activation,pq)",
            approval,
        )
        self.assertIn(
            "tryverifyEnrolled(transcript.sender_key_id,",
            function_flow(codec, "verify"),
        )
        enrolled = function_flow(codec, "verifyEnrolled")
        self.assertIn(
            "family.verifyEnrolled(expected,public,message,signature)catch",
            enrolled,
        )
        detached = (ROOT / "antfly/src/metadata/detached_proof.zig").read_text()
        self.assertIn(
            "self.verifyEnrolled(pin,public,message,raw)catchreturnerror.Forbidden;",
            function_flow(detached, "verifyPinned"),
        )
        self.assertIn(
            "trysigning.verifyPinnedPq(pin,public,message,self.context(),raw);",
            function_flow(detached, "verifyEnrolled"),
        )
        signer = (root / "managed_checkpoint_signer.zig").read_text()
        self.assertIn("tryfamily.signRaw(&pq,digest);", function_flow(signer, "sign"))
        self.assertIn("returnself.family().context();", function_flow(codec, "context"))
        identity = (
            ROOT / "antfly-embedded/src/storage/db/root_signing_identity.zig"
        ).read_text()
        pinned = function_flow(identity, "verifyPinnedPq")
        self.assertLess(pinned.index("pqKeyId(public)"), pinned.index("tryverifyPq("))

    def test_public_root_checks_use_validated_identity_without_retaining_seed(self):
        identity = (
            ROOT / "antfly-embedded/src/storage/db/root_signing_identity.zig"
        ).read_text()
        public = function_flow(identity, "readPublic")
        self.assertIn("deferstd.crypto.secureZero(u8,&state.seed)", public)
        root = ROOT / "antfly/src/data"
        runtime = (root / "runtime.zig").read_text()
        registration = function_flow(runtime, "prepareNativeReporterRegistration")
        self.assertIn("if(known_key)trysigning.loadPublic(", registration)
        self.assertIn("elsetrysigning.loadOrCreatePublic(", registration)
        bootstrap = (root / "managed_replica.zig").read_text()
        self.assertIn(".loadPublic(", function_flow(bootstrap, "admitBootstrapTicket"))
        self.assertIn(
            ".loadPublic(", function_flow(runtime, "raftIndexValidationControl")
        )
        owner = (root.parent / "capi/server_owner.zig").read_text()
        control = function_flow(owner, "storageOwnerNativeIndexControlJson")
        self.assertIn(".storage_db_root_signing_identity.loadPublic(", control)
        self.assertNotIn(".storage_db_root_signing_identity.load(", control)
        sign = function_flow(runtime, "countersignNativeReporter")
        self.assertIn("deferstd.crypto.secureZero(u8,&root.seed)", sign)

    def test_native_reporter_enrolls_before_signing_and_rechecks_on_apply(self):
        root = ROOT / "antfly/src"
        standalone = (root / "standalone/runtime.zig").read_text()
        activate = function_flow(standalone, "activateNativeReporter")
        self.assertLess(
            activate.index("nativeReporterRestartProgress("),
            activate.index("ensureNativeReporterVerifier("),
        )
        self.assertLess(
            activate.index("ensureNativeReporterVerifier("),
            activate.index("prepareNativeReporterRestart("),
        )
        enroll = function_flow(standalone, "ensureNativeReporterVerifier")
        self.assertLess(
            enroll.index("nativeReporterPqKeyId("), enroll.index("preparePqIdentity(")
        )
        self.assertIn("requireNativeIndexLease()", enroll)
        self.assertIn(".native_root_enrollment=", enroll)
        runtime = (root / "data/runtime.zig").read_text()
        self.assertNotIn(
            ".sign(", function_flow(runtime, "prepareNativeReporterRegistration")
        )
        sign = function_flow(runtime, "countersignNativeReporter")
        self.assertIn("loadPqIdentity(", sign)
        self.assertNotIn("preparePqIdentity(", sign)
        self.assertIn(".signHybrid(", sign)
        self.assertLess(
            activate.index("observeStandaloneNativeReporter("),
            activate.index("confirmNativeReporter("),
        )
        self.assertIn(
            "if(!self.native_reporter_admitted)returnerror.StoreRegistrationRequired",
            function_flow(runtime, "admittedNativeReporter"),
        )
        self.assertIn(
            "tryself.admittedNativeReporter()",
            function_flow(runtime, "publishNativeOwnerGroupAlloc"),
        )
        store = (root / "metadata/storage/apply_store.zig").read_text()
        admit = function_flow(store, "checkStandaloneNativeOwnerTxn")
        self.assertIn(
            "nativeReporterVerifierTxn(txn,group_id,activation.version,request.identity))orelsereturnerror.StoreRootEnrollmentChanged",
            admit,
        )
        self.assertIn(
            "request.verifyReporterAtActivation(activation.version,verifier)", admit
        )

    def test_native_reporter_has_one_proof_policy_for_recovery_and_admission(self):
        root = ROOT / "antfly/src/metadata"
        reporter = (root / "standalone_native_owner.zig").read_text()
        self.assertNotIn("standalone-native-reporter/v2", reporter)
        self.assertNotIn("pub fn sign(", reporter)
        self.assertIn(
            "self.reporter_mldsa87==null", function_flow(reporter, "validate")
        )
        self.assertIn("fn signRoot(", reporter)
        self.assertNotIn("pub fn signRoot(", reporter)
        hybrid = function_flow(reporter, "signHybrid")
        self.assertLess(
            hybrid.index(".signRoot("), hybrid.index(".native_reporter.sign(")
        )

        store = (root / "storage/apply_store.zig").read_text()
        self.assertNotIn("released_reporter_fixture", store)
        self.assertIn(
            "if(!builtin.is_test)@compileError(",
            function_flow(store, "nativeReporterTestKey"),
        )
        admission = function_flow(store, "updateStandaloneCatalog")
        for route in (
            "checkStandaloneNativeOwnerTxn",
            "applyNativeReporterRestartTxn",
            "requireNativeRestartHeader",
        ):
            self.assertIn(
                "ProofPolicy.native_reporter.version()", function_flow(store, route)
            )
        floor = admission.index("ProofPolicy.native_reporter.version()")
        for write in (
            "applyNativeReporterRestartTxn(",
            "registerStandaloneNativeOwnerTxn(",
        ):
            self.assertLess(floor, admission.index(write))
        snapshot = function_flow(store, "validateNativeRestartSnapshot")
        self.assertNotIn("break:blknull", snapshot)
        self.assertIn(
            "request.verifyReporterAtActivation(activation.value.version,verifier)",
            snapshot,
        )
        self.assertIn(
            "if(!ProofPolicy.native_reporter.active(version))returnerror.InvalidStandaloneNativeOwner;"
            "tryself.validate();tryself.verifyPq(public);",
            function_flow(reporter, "verifyReporterAtActivation"),
        )
        self.assertIn(
            "detached.Family.native_reporter.admit(public,&self.reporter_mldsa87)",
            function_flow(reporter, "verifyPq"),
        )

    def test_native_boot_submissions_require_hybrid_proofs_before_proposal(self):
        root = ROOT / "antfly/src/metadata"
        fixture = function_flow(
            (root.parent / "api/kernel_owner_source.zig").read_text(),
            "qualifyVolatileFailedClose",
        )
        self.assertLess(
            fixture.index('if(!@import("builtin").is_test)@compileError('),
            fixture.index("SignedBinding.sign("),
        )
        service = (root / "sql/relation_lifecycle/boot_service.zig").read_text()
        for name in ("submit", "submitStandalone"):
            flow = function_flow(service, name)
            self.assertLess(
                flow.index("Request.parseSubmission("),
                flow.index("sqlRelationBootPreflightJson("),
            )
        store = (root / "storage/apply_store.zig").read_text()
        boot = (root / "sql/relation_lifecycle/boot_wire.zig").read_text()
        self.assertIn("returnparse(a,bytes);", function_flow(boot, "parseSubmission"))
        parse = function_flow(boot, "parse")
        for field in ("boot_mldsa87", "sql_binding_mldsa87"):
            self.assertLess(
                parse.index(
                    f"trydetached.requireCanonicalSignature(&parsed.value.{field});"
                ),
                parse.index("tryparsed.value.verify();"),
            )
        self.assertIn("if(proof.version!=2)returnerror.Forbidden;", parse)
        decoder = function_flow(
            (root / "schema_reader_wire.zig").read_text(),
            "sqlRelationBootDecoderVersion",
        )
        self.assertIn("protocol.lost_native_settlement_version", decoder)
        self.assertIn("Policy.sql_binding.version()", decoder)
        self.assertNotIn("sql_relation_persistence_version", decoder)
        replay = function_flow(store, "applySqlRelationBootTxn")
        self.assertIn("Request.parse(", replay)
        self.assertLess(
            replay.index("request.verifyBootPq(verifier)"),
            replay.index("stageSqlBindingProofTxn("),
        )

    def test_live_boot_and_managed_read_require_active_enrollment(self):
        root = ROOT / "antfly/src/metadata"
        store = (root / "storage/apply_store.zig").read_text()
        for method, family in (
            ("sqlBindingPolicyTxn", "sql_binding"),
            ("managedReadVerifierTxn", "managed_file"),
        ):
            flow = function_flow(store, method)
            decision = flow.index(f"constdecision=tryProofPolicy.{family}.negotiate(")
            key = flow.index("decision.requiredVerifier(")
            self.assertLess(decision, key)
            self.assertNotIn("decision.verifier(", flow)
        boot = (root / "sql/relation_lifecycle/boot_wire.zig").read_text()
        flow = function_flow(boot, "verifyBootPq")
        self.assertIn("public:*constsigning.PqPublicKey", flow)
        self.assertIn("Family.boot.require(public,&self.boot_mldsa87)", flow)
        self.assertIn("tryself.bootMessage(evidence.keyId())", flow)
        for path, function, family in (
            ("managed_table_file.zig", "verifyRead", "read"),
            ("fk_initial_retirement_wire.zig", "verifyEnrolled", "fk_page"),
            ("fk_initial_retirement_auth.zig", "verifyEnrolled", "fk_ack"),
        ):
            check = function_flow((root / path).read_text(), function)
            self.assertIn("public:*const", check)
            self.assertIn(f"Family.{family}.require(public,", check)
        stage = function_flow(store, "stageSqlBindingProofTxn")
        self.assertIn("public:*constStoreRootSigning.PqPublicKey", stage)
        self.assertLess(
            stage.index("tryproof.verifyPq(public,&signature)"),
            stage.index("trytxn.put("),
        )

    def test_command_inventory_distinguishes_writes_from_switch_arms(self):
        source = """
            fn submit() void {
                const first = Command{ .accept = bytes };
                switch (first) { .accept => return, else => {} }
                _ = first.accept == bytes;
                _ = @unionInit(Type(A, B), "accept", bytes);
                @field(first, "accept") = bytes;
            }
            test "fixture" { _ = Command{ .accept = bytes }; }
        """
        self.assertEqual(
            list(operations(source, {"accept"}, writes_only={"accept"})),
            [
                ("submit", "accept"),
                ("submit", "@unionInit:accept"),
                ("submit", "@field:accept"),
            ],
        )

    def test_index_delivery_command_constructors_require_review(self):
        root = ROOT / "antfly/src"
        accept = "accept_relational_index_delivery"
        complete = "complete_relational_index_source"
        commands = {accept, complete}
        store = "metadata/storage/apply_store.zig"
        catalog = "system_catalog/operations.zig"
        reviewed = [
            (catalog, "acceptRelationalIndexSource", accept),
            (catalog, "completeRelationalIndexSource", complete),
            (store, "testDurableSourceAcceptance", accept),
        ]
        for command in commands:
            reviewed.extend(
                [
                    ("standalone/runtime.zig", "systemCatalogAdmitted", command),
                    (store, "decodeTransitionCommand", command),
                    (store, "testDurableSourceCompletion", command),
                ]
            )
        actual = []
        for path in root.rglob("*.zig"):
            source = path.read_text()
            if not any(command in source for command in commands):
                continue
            for owner, operation in operations(source, commands, writes_only=commands):
                if operation != "protect_pages":
                    actual.append((path.relative_to(root).as_posix(), owner, operation))
        self.assertCountEqual(actual, reviewed)

    def test_index_delivery_submissions_require_hybrid_preflight(self):
        # Ordered replay can use the original decoder. Live callers must
        # validate the exact command before submitting it, even when the
        # request itself contains no PQ fields to raise its decoder floor.
        root = ROOT / "antfly/src"
        store = (root / "metadata/storage/apply_store.zig").read_text()
        catalog = (root / "system_catalog/operations.zig").read_text()
        standalone = function_flow(
            (root / "standalone/runtime.zig").read_text(), "systemCatalogAdmitted"
        )
        client = (root / "storage/metadata_raft_apply_client.zig").read_text()
        owner = function_flow(
            (root / "capi/server_owner.zig").read_text(), "metadataApplyStoreProjection"
        )
        for action, suffix, command, duplicate in (
            (
                "accept",
                "Acceptance",
                "accept_relational_index_delivery",
                "!prepared.changed",
            ),
            (
                "complete",
                "Completion",
                "complete_relational_index_source",
                "prepared.source_bytes==null",
            ),
        ):
            with self.subTest(action=action):
                method = "validateRelationalIndexSource" + suffix
                validate = function_flow(store, method)
                self.assertIn(
                    "varprepared=tryself.parseRelationalIndexSource"
                    + suffix
                    + "Txn(&txn,group,bytes);deferprepared.deinit();"
                    + f"if({duplicate})return.{{.submit=false}};"
                    + "_=tryself.requireTopologyActivationTxn("
                    + "&txn,group,ProofPolicy.index_publication.version());"
                    + "return.{.submit=true};",
                    validate,
                )
                submit = function_flow(catalog, action + "RelationalIndexSource")
                self.assertIn(
                    f"constpreflight=trystore.{method}(svc.metadata_group_id,bytes);"
                    "trycontext.ensureActive();"
                    "constreceipt=if(preflight.submit)"
                    "trysvc.proposeTransitionCommandWithReceipt(.{."
                    + command
                    + "=bytes})elsenull;"
                    "svc.unlockCatalogMutation();gate_held=false;"
                    "if(receipt)|pending|trycommit_receipt.awaitReceipt(svc,context,pending,.workflow);"
                    "constobserved=store.relationalIndexSourceAcceptanceStatusJson(",
                    submit,
                )
                check = "isAccepted" if action == "accept" else "isCompleted"
                self.assertIn(
                    f"if(!(parsed.value.{check}(request)catchreturnerror.MetadataMutationOutcomeUnknown))"
                    "returnerror.MetadataMutationOutcomeUnknown;returnobserved;",
                    submit,
                )
                arm = ".relational_index_source_" + action
                local = standalone.split(arm + "=>|request|{", 1)[1]
                self.assertIn(
                    f"constpreflight=trystore.{method}(group_ids.main_metadata_group_id,bytes);"
                    "trycontext.ensureActive();if(preflight.submit){"
                    "constprior_revision=self.durable_revision;"
                    "store.applyStandaloneCommand(group_ids.main_metadata_group_id,.{."
                    + command
                    + "=bytes})",
                    local,
                )
                route = arm + "_preflight"
                self.assertIn(
                    "returnself.catalogProjection(index_delivery.Preflight,self.alloc,group_id,.{"
                    + route
                    + "=bytes});",
                    function_flow(client, method),
                )
                self.assertIn(
                    route
                    + "=>|input|{constpreflight=handle.store."
                    + method
                    + "(group_id,input)catch|err|break:blkstorageOwnerStatusFromError(err);"
                    + "break:blkmetadataProjectionJson(alloc,out_json,preflight);",
                    owner,
                )

    def test_consensus_receipts_require_shared_hybrid_proofs(self):
        root = ROOT / "antfly/src"
        for module, family, failure in (
            ("metadata/quepaxa_split_cutover.zig", ".quepaxa_split_cutover", None),
            (
                "metadata/quepaxa_successor_plan.zig",
                ".quepaxa_successor_readiness",
                "InvalidSuccessorReadiness",
            ),
            (
                "replication/return_readiness.zig",
                "family",
                "InvalidReturnReadinessSignature",
            ),
        ):
            with self.subTest(module=module):
                source = (root / module).read_text()
                self.assertRegex(source, r"proof: [^?\n]*ConsensusProof,")
                self.assertIn(
                    f"ConsensusProof.sign({family},", function_flow(source, "sign")
                )
                # The successor plan also verifies the metadata activation.
                # Inspect the actual receipt on both sides of this check.
                if family == ".quepaxa_successor_readiness":
                    receipt = source.split("pub const ReadyReceipt = struct {", 1)[1]
                    self.assertIn(
                        f"ConsensusProof.sign({family},", function_flow(receipt, "sign")
                    )
                else:
                    receipt = source
                verify = function_flow(receipt, "verify")
                if family == "family":
                    self.assertIn(
                        "const family = detached.Family.raft_return_readiness;", source
                    )
                    self.assertIn("destination.pq_key_idorelsereturnerror.", verify)
                    self.assertIn(
                        "if(!std.mem.eql(u8,&pin,&actual))returnerror.", verify
                    )
                call = f"self.proof.verify({family},"
                if failure:
                    self.assertIn(call, verify)
                    self.assertTrue(verify.endswith(f"catchreturnerror.{failure};}}"))
                else:
                    self.assertIn("try" + call, verify)

    def test_quepaxa_schema_replay_authenticates_current_and_retained_epochs(self):
        # A signature verifies the assignment, but only the enrollment row
        # identifies which ML-DSA key could authorize that historical cut.
        root = ROOT / "antfly/src/metadata/schema_validation"
        epoch = (root / "root_epoch.zig").read_text()
        ledger = (root / "ledger.zig").read_text()
        self.assertIn("proof:ConsensusProof,", "".join(t.value for t in tokens(epoch)))
        self.assertIn(
            "self.lineage.quepaxa_replay.proof=tryConsensusProof.sign("
            ".quepaxa_schema_replay,root,pq,tryself.quepaxaReplayDigest());",
            function_flow(epoch, "signQuePaxaReplay"),
        )
        self.assertIn(
            "self.lineage.quepaxa_replay.proof.verify(.quepaxa_schema_replay,"
            "signer.public_key,tryself.quepaxaReplayDigest())catchreturnerror.InvalidGenerationPublication;",
            function_flow(epoch, "requireDestination"),
        )
        enrollment = function_flow(epoch, "verifyReplayEnrollment")
        self.assertIn(
            "retainedRootVerifier(fixed.allocator(),reader,group,signer);",
            enrollment,
        )
        self.assertIn(
            "if(!self.lineage.quepaxa_replay.proof.matchesEnrollment(public))"
            "returnerror.InvalidGenerationPublication;",
            enrollment,
        )
        self.assertIn(
            "tryrequest.requireDestination(head,owner,retained);"
            "tryrequest.verifyReplayEnrollment(txn,request.lookup.group);",
            function_flow(ledger, "prepareRootAdoption"),
        )
        self.assertIn(
            "tryself.request.requireDestination(head,self.source_owner,retained);",
            function_flow(epoch.split("pub const Epoch = struct {", 1)[1], "validate"),
        )
        self.assertIn(
            "tryresult.validate(head,retained);"
            "tryresult.request.verifyReplayEnrollment(txn,lookup.group);",
            function_flow(ledger, "readRootEpoch"),
        )

    def test_statement_proofs_require_the_current_or_retained_dual_pin(self):
        root = ROOT / "antfly/src/metadata/storage"
        source = (root / "statement_activation.zig").read_text()
        # A voter prefix and a Raft term are distinct encodings. Every path
        # must issue and verify the same family via the shared dual-key seal.
        implementation = source.split("const MergeFixture = struct", 1)[0]
        flow = "".join(t.value for t in tokens(implementation))
        for family, count in (("owner", 2), ("copy", 1), ("freeze", 1), ("ack", 2)):
            self.assertEqual(flow.count(f"Seal.issue(.statement_{family},"), count)
            self.assertEqual(
                flow.count(f".signature.verify(.statement_{family},"), count
            )
        seal = (root / "statement_seal.zig").read_text()
        self.assertIn(
            "ConsensusProof.sign(family,signer.root,&signer.pq,payload)",
            function_flow(seal, "issue"),
        )
        verify = function_flow(seal, "verify")
        self.assertIn("tryself.requireWitness()", verify)
        self.assertIn(
            "if(!std.meta.eql(key.pq_id,tryproof.keyId()))returnerror.InvalidTimelineOwner;",
            verify,
        )
        self.assertIn("tryproof.verify(family,key.classical,payload);", verify)
        store = (root / "apply_store.zig").read_text()
        seed = function_flow(store, "seedStatementCover")
        guard = seed.index('if(!@import("builtin").is_test)@compileError(')
        self.assertLess(guard, seed.index("Ed25519.KeyPair.generateDeterministic("))
        # Exercise the same verified enrollment path on every scale-test
        # issuer. No fixture is allowed to seed a verifier row directly.
        issue = seed.index(".hybridEnrollment(a,incarnation,place.node,place.store,")
        self.assertLess(guard, issue)
        self.assertLess(
            issue,
            seed.index("trystore.applyStoreRootEnrollmentTxn(&txn,group,enrollment);"),
        )
        self.assertNotIn(".pqKey(", seed)
        fixture = function_flow(source, "signCoverFixture")
        self.assertLess(
            fixture.index('if(!@import("builtin").is_test)@compileError('),
            fixture.index("returnsignCoverUsing("),
        )
        self.assertIn(
            "returnsignCoverUsing(a,intent,installed,&.{signer},null);",
            function_flow(source, "signCover"),
        )
        current = function_flow(store, "statementCurrentPinTxn")
        self.assertIn("self.storeRootEnrollmentTxn(txn,group,", current)
        self.assertIn(
            "self.storeRootAuthorityTxn(txn,group,claim.store,claim.root)).successor!=null)returnnull;",
            current,
        )
        self.assertIn("self.storeRootPqKeyTxn(txn,group,enrolled)", current)
        historical = function_flow(
            store.split("const ColdCover = struct", 1)[1], "enrolled"
        )
        self.assertIn("store_root_enrollment.Identity.decodeRecord(", historical)
        self.assertIn(".lookupVerifier(txn,group,id)", historical)
        self.assertIn(".pq_id=id.pq_key_id.?", historical)

    def test_statement_references_cannot_replace_a_full_dual_key_seal(self):
        root = ROOT / "antfly/src/metadata/storage"
        seal = (root / "statement_seal.zig").read_text()
        for owner in ("StatementSigner", "Seal"):
            fixture = function_flow(
                seal.split(f"pub const {owner} = struct", 1)[1], "fixture"
            )
            self.assertIn('if(!@import("builtin").is_test)@compileError(', fixture)
        self.assertIn(
            'hash.update("antfly/statement/evidence/v1");'
            "hash.update(classical);hash.update(witness);",
            function_flow(seal, "commitment"),
        )
        issue = function_flow(seal, "issue")
        self.assertIn(
            "tryproof_text.Decoder.decode(bytes[0..public_len],&proof.public);", issue
        )
        self.assertIn(
            "bytes[public_len..].*=trydetached.decodeSignature(&proof.mldsa87);", issue
        )
        self.assertIn(".digest=commitment(&proof.signature,&bytes)", issue)
        wire = function_flow(seal.split("pub const Seal = struct", 1)[1], "jsonParse")
        self.assertIn(
            "tryevidence.decode(@sizeOf(Witness));result.attach(&witness)catchreturnerror.UnexpectedToken;",
            wire,
        )
        digest = "!std.meta.eql(self.digest,commitment(&self.classical,witness))"
        self.assertIn(
            f"if(self.witness!=nullor{digest})returnerror.InvalidTimelineOwner;"
            "self.witness=witness.*;",
            function_flow(seal, "attach"),
        )
        self.assertIn(
            "elsereturnerror.InvalidTimelineOwner;"
            f"if({digest})returnerror.InvalidTimelineOwner;returnwitness;",
            function_flow(seal, "requireWitness"),
        )

    def test_paged_statement_recovery_uses_ordered_encrypted_catalogs(self):
        root = ROOT / "antfly/src/metadata/storage"
        source = (root / "apply_store.zig").read_text()
        fixture = (root / "statement_cover_fixture.zig").read_text()
        # Both the 65- and 4,096-range workloads exercise the same adapter.
        for backend in ("raft", "quepaxa"):
            for size in ("max_ranges", "per_page + 1"):
                self.assertIn(
                    f"try qualifyPagedActivation(.{backend}, statement_evidence.{size});",
                    source,
                )
        run = function_flow(source, "qualifyPagedActivation")
        self.assertNotIn("applyStandaloneCommand(", run)
        self.assertNotIn(".installSnapshot(", run)
        self.assertEqual(run.count("statement_cover.protectedStore("), 2)
        self.assertIn("statement_cover.Log{.backend=backend,.group=group}", run)
        self.assertLess(run.index("log.checkpoint(&leader)"), run.index("log.recover("))
        self.assertLess(
            run.index("log.recover("),
            run.index("replica.getStatementPreparationWithBudget("),
        )
        self.assertLess(
            run.index("log.verify(&completed)"), run.index('"paged activation backend=')
        )
        self.assertIn("create_if_missing=false;", function_flow(fixture, "reopen"))
        self.assertIn("store.enrollQuePaxaGroup(", function_flow(fixture, "start"))
        append = function_flow(fixture, "append")
        self.assertIn("store.applyCommittedBatch(", append)
        self.assertIn(
            "qp.membership.extend(self.prefix,epoch,qp.commandDigest(", append
        )
        self.assertIn("store.applyQuePaxaEntry(", append)
        self.assertIn("expectError(error.WrongApplicationHistory,", append)
        install = function_flow(fixture, "install")
        self.assertIn(
            ".raft=>tryt.expect(trystore.snapshotBuilder().installSnapshot(", install
        )
        self.assertIn("constcut=trySnapshot.open(", install)
        self.assertIn("store.installQuePaxaSnapshot(", install)
        self.assertIn("expectError(error.InvalidMetadataSnapshot,", install)

    def test_statement_pages_bind_the_exact_command_and_witness_slots(self):
        source = (
            ROOT / "antfly/src/metadata/storage/statement_evidence.zig"
        ).read_text()
        # The inline form and the staged form use the same checked seals.
        self.assertIn("tryseal.requireWitness()", function_flow(source, "writeSeal"))
        self.assertIn("tryseal.attach(", function_flow(source, "readSeal"))
        self.assertIn("trysig.requireWitness()", function_flow(source, "encodePage"))
        page = function_flow(source, "read")
        self.assertIn("tryvector.pageCount(offset);", page)
        self.assertIn(
            "if(bytes.len!=header_len+count*@sizeOf(Witness))returnerror.InvalidTableTransitionFence;",
            page,
        )
        init = function_flow(source, "init")
        self.assertIn('hash.update("antfly/statement/vector/v1");', init)
        self.assertIn("hash.update(&.{@backingInt(kind)});", init)
        for field in ("group", "table", "@intCast(count)"):
            self.assertIn(f",{field},.big);", init)
        self.assertIn("hash.update(&identity);hash.update(compact);", init)
        attach = function_flow(source, "attachSlice")
        self.assertIn(
            "if(!std.meta.eql(self,frame.vector)orrows.len==0orstart<frame.offset)"
            "returnerror.InvalidTableTransitionFence;",
            attach,
        )
        self.assertIn("constat=start-frame.offset;", attach)
        self.assertIn("for(rows,at..)|*row,i|", attach)
        self.assertIn("trysig.attach(frame.witness(i));", attach)

    def test_statement_retry_hints_require_fresh_authority_and_exact_pages(self):
        root = ROOT / "antfly/src"
        store = (root / "metadata/storage/apply_store.zig").read_text()
        check = function_flow(store, "validateStatementPreparationTxn")
        for required in (
            "tryintent.digest(",
            "if(check.incarnation)|incarnation|if(!std.meta.eql(incarnation,intent.incarnation))returnfalse;",
            "check.digest,digest",
            "record.name,check.name",
            "tryself.statementRouteAtFenceTxn(",
        ):
            self.assertIn(required, check)
        probe = function_flow(store, "statementPageMatchesProbe")
        self.assertIn("tryprobe.validate()", probe)
        self.assertIn("probe.matches(saved)", probe)
        self.assertNotIn(".put(", probe)
        runtime = (
            (root / "data/runtime.zig")
            .read_text()
            .split("const RemoteInstallation = struct", 1)[1]
        )
        cached = function_flow(runtime, "read")
        self.assertLess(
            cached.index("tryclient.confirmStatementPreparation("),
            cached.index("returnnull;"),
        )
        load = function_flow(runtime, "load")
        self.assertLess(load.index("self.read("), load.index("cached.?.intent"))
        self.assertIn("tryremote.acceptMetadataIdentityWithBudget(", load)

    def test_statement_installation_uses_pinned_bytes_and_new_authority(self):
        root = ROOT / "antfly/src"
        store = (root / "metadata/storage/apply_store.zig").read_text()
        view = function_flow(store, "pinnedView")
        self.assertIn("read.snapshotCacheKey(buf)orelsereturnnull;", view)
        self.assertIn("txn.payload_session!=null", view)
        confirmation = function_flow(store, "statementPreparationMatches")
        self.assertIn(".incarnation=check.incarnation", confirmation)
        self.assertLess(
            confirmation.index("tryself.validateStatementPreparationTxn("),
            confirmation.index("self.preparation_confirmation.remember("),
        )
        self.assertIn(
            "matches(key,group,check)){trybudget.checkpoint();returntrue;",
            confirmation,
        )
        runtime = (root / "data/runtime.zig").read_text()
        local = runtime.split("const LocalInstallation = struct", 1)[1]
        load = function_flow(local, "load")
        self.assertLess(
            load.index("trysvc.ensureLinearizableReadWithContext("),
            load.index("trystore.statementPreparationMatches("),
        )
        remote = (root / "metadata/http_server.zig").read_text()
        for first_read in (load, function_flow(remote, "readStatementPreparation")):
            self.assertIn("store.getStatementPreparationForInstall(", first_read)
            self.assertNotIn("store.getTable(", first_read)
        pending = function_flow(store, "readPendingPreparation")
        self.assertIn(
            "self.validateStatementPreparationTxn(&txn,group,table,bytes,expected,budget)",
            pending,
        )
        entry = function_flow(local, "installPreparedStatement")
        self.assertIn(
            "returnself.installPreparedStatementAtPhase(reader,table,table_id,group,budget,&phase)catch|err|{",
            entry,
        )
        self.assertIn("returnerr;", entry)
        install = function_flow(local, "installPreparedStatementAtPhase")
        self.assertIn("deferpreparation.release();", install)
        self.assertEqual(install.count("tryreader.load("), 2)
        before, after = install.split("varcurrent=tryreader.load(", 1)
        self.assertIn("self.preflightStatementInstall(", before)
        self.assertIn("budget,&preparation);", after)
        self.assertLess(
            after.index("trycurrent.require(table_id,digest);"),
            after.index("tryself.appendStatementInstallLocked("),
        )

        self.assertIn("PreparedInstall.init(", before)
        self.assertIn("current.digest,&proposal,", after)
        append = function_flow(runtime, "appendStatementControlLocked")
        self.assertNotIn("decodeInstall(", append)
        self.assertIn("tryinstall.require(group,", append)
        self.assertIn("tryself.statementBarrierLocked(", append)
        self.assertIn("trypreflight.requireStatementInstall(", append)
        self.assertIn("observeMergeMembership(", append)
        route = (root / "data/statement_route.zig").read_text()
        prepared = route[route.index("pub const PreparedInstall = struct") :]
        self.assertIn(
            "trydecodeInstall(a,group,position,bytes)", function_flow(prepared, "init")
        )

    def test_statement_pages_never_stand_in_for_committed_proofs(self):
        root = ROOT / "antfly/src/metadata"
        service = (root / "service.zig").read_text()
        probe = service.split("const DecoderProbe = enum", 1)[1]
        self.assertIn(
            ".stage_statement_page=>|bytes|_=trystatement_pages.Page.read(bytes),",
            function_flow(probe, "inspect"),
        )
        self.assertIn(
            ".publication,.retirement=>true,.activation,.decision=>false,",
            function_flow(service, "resumesStatementSplit"),
        )
        self.assertIn(
            "returnif(self==.topology)0elsemetadata_topology_protocol.statement_version;",
            function_flow(probe, "minimumVersion"),
        )
        self.assertIn(
            "returnself==.topologyor(status.statement_decoderand"
            "status.table_topology_protocol_version>=self.minimumVersion());",
            function_flow(probe, "accepts"),
        )
        store = (root / "storage/apply_store.zig").read_text()
        stage = function_flow(store, "stageStatementPageTxn")
        self.assertIn("if(descriptor.group!=group)return;", stage)
        # Staging has no authority to upgrade a legacy table's decoder.
        self.assertNotIn("requireStatementFormatTxn(", stage)
        self.assertLess(
            stage.index("if(identity.statement_format!=.native)return;"),
            stage.index("trytxn.put(key,bytes);"),
        )
        self.assertIn(
            "trystatement_evidence.key(&buf,group,table,descriptor.kind,page.offset);",
            stage,
        )
        # Once the decision commits, publication can attach more evidence
        # but must never replace the decision's retained verifier pages.
        self.assertIn("if(decided!=(descriptor.kind==.publication))return;", stage)
        read = function_flow(store, "hydrateStatementPages")
        self.assertIn(
            "trystatement_evidence.Vector.init(kind,group,table,rows.len,compact)", read
        )
        self.assertIn(
            "while(offset<rows.len):(offset+=statement_evidence.per_page)", read
        )
        self.assertIn(
            "trystatement_evidence.key(&buf,group,table,kind,offset))orelsereturnfalse;"
            "vector.attach(offset,page,@constCast(rows))catchreturnfalse;",
            read,
        )
        # Missing pages must not reach an authority check or publication.
        # Match the vector passed to both the page reader and its consumer.
        for owner, args, failure, check in (
            (
                "applyStatementTimelineTxn",
                "intent.table,.activation,bytes,cmd.acknowledgments",
                "return;",
                "cmd.acknowledgments[i].verifyPlacement(",
            ),
            (
                "applyStatementSplitDecisionTxn",
                "prior.table,.decision,bytes,decision.proofs",
                "return;",
                "self.verifiedFrozenSplitTxn(",
            ),
            (
                "publishStatementSplitTxn",
                "command.table,.decision,raw,cut.proofs",
                "returnerror.InvalidTableTransitionFence;",
                "tryverifyFrozenCover(",
            ),
            (
                "publishStatementSplitTxn",
                "command.table,.publication,bytes,command.owners",
                "return;",
                "for(command.owners,0..)|owner,i|",
            ),
            (
                "retirementMatchesTxn",
                "prior.table,.retirement,bytes,proof.acknowledgments",
                "returnfalse;",
                "ack.verifyPlacement(",
            ),
        ):
            with self.subTest(owner=owner, args=args):
                flow = function_flow(store, owner)
                required = (
                    f"if(!tryhydrateStatementPages(txn,group,{args},.{{}})){failure}"
                )
                self.assertLess(flow.index(required), flow.index(check))
        publication = function_flow(store, "publishStatementSplitTxn")
        self.assertIn(
            "owner.verifyPair(&plan,i,cut.proofs[i..][0..2].*,keys,cut.sequence,active_key)catchreturn;",
            publication,
        )
        self.assertIn(
            "owner.verify(&plan,i,cut.proofs[parent],old_key,cut.sequence,active_key)catchreturn;",
            publication,
        )
        self.assertIn(
            ".stage_statement_page=>metadataSnapshotProjectionBit(.statement_witness),",
            function_flow(store, "transitionCommandProjectionMask"),
        )
        restore = function_flow(store, "validateSnapshotForInstall")
        self.assertIn(
            "trytrimStatementPages(txn,group,prior.table,.decision,"
            "trystatement_evidence.committedPages(decision.proofs.len));",
            function_flow(store, "applyStatementSplitDecisionTxn"),
        )
        self.assertIn("if(cancelled)|flag|.fromAtomic(flag)else.none", restore)
        attached = restore.index(
            "constcomplete=ApplyStore.hydrateStatementPages(&reference_reader,group_id,"
            "cut.prior.table,.decision,row.value,cut.proofs,witness_budget)catch"
        )
        complete = restore.index(
            "if(!complete)returnerror.InvalidMetadataSnapshot;", attached
        )
        verified = restore.index(
            "ApplyStore.verifyFrozenCover(alloc,context,&reference_reader,group_id,"
            "cut.prior,cut.split,cut.sequence,cut.proofs,witness_budget)catch",
            complete,
        )
        self.assertLess(attached, complete)
        self.assertLess(complete, verified)
        self.assertLess(
            verified,
            restore.index("if(committed_pages!=0)returnerror.InvalidMetadataSnapshot;"),
        )

    def test_consensus_proof_authenticates_both_keys_and_the_same_transcript(self):
        source = (ROOT / "antfly/src/metadata/detached_proof.zig").read_text()
        codec = source.split("pub const ConsensusProof = struct {", 1)[1]
        self.assertIn(
            "mldsa87:EncodedSignature,", "".join(t.value for t in tokens(codec))
        )
        self.assertIn(
            "hash.update(family.context());hash.update(&pubkey);"
            "hash.update(&pin);hash.update(&digest);",
            function_flow(codec, "transcript"),
        )
        # An approved primitive inventory alone cannot detect a dropped second
        # check, an ignored failure, or a key omitted from the transcript.
        self.assertTrue(
            function_flow(codec, "verify").endswith(
                "if(!self.matchesEnrollment(&public))returnerror.Forbidden;"
                "constmessage=transcript(family,classical_public,signing.pqKeyId(&public),digest);"
                "signing.verify(classical_public,&message,self.signature)catchreturnerror.Forbidden;"
                "tryfamily.bind(&public,&self.mldsa87).verify(&message);}"
            )
        )
        evidence = source.split("pub const Evidence = struct {", 1)[1]
        self.assertIn(
            "tryself.family.verifyRaw(self.public,message,&trydecodeSignature(self.encoded));",
            function_flow(evidence, "verify"),
        )
        self.assertIn(
            "signing.verifyPq(public,message,self.context(),raw)catchreturnerror.Forbidden;",
            function_flow(source, "verifyRaw"),
        )

    def test_replica_repair_requires_committed_source_coverage(self):
        source = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        proof = function_flow(source, "replicaRepairSourcesComplete")
        for guard in (
            "intent.trigger!=.catalog_admission",
            ".dense_vector,.sparse_vector=>{if(intent.source_replay_state!=.pending)returnfalse",
            "cfg.kind!=intent.kind",
            ".graph=>if(intent.trigger!=.catalog_admissionandintent.trigger!=.replay_artifact_unavailable)returnfalse",
            "intent.work_class!=.initial_build",
            "graph.artifact_sources.len==0or!ordinaryReplicaAdjacency(&graph)",
            "authority(&read))orelsereturnfalse",
            "cfg.coverage_generation==0",
            "activeSourceGraphGeneration(alloc,&read,authority,intent.index_name)",
            "generation!=cfg.coverage_generationor!tryorderedIndexRepairSummaryClean(alloc,&read,intent.index_name)",
            "types.indexConfigHash(cfg.*)!=intent.config_hash",
            ".authority(&read)==null",
            ".replicaSourcesComplete(alloc,&read,plan.plan(),self.root_incarnation,sources)",
            "plan.generation()==self.core.index_manager.writePlanGeneration()",
        ):
            self.assertIn(guard, proof)
        # Field adjacency can be projected when the same committed source
        # ledger proves its generation. TTL and special topologies still need
        # the owner, as does an invalid field binding.
        ordinary = function_flow(source, "ordinaryReplicaAdjacency")
        for guard in (
            "if(graph.ttl_duration_ns!=0)returnfalse",
            "if(edge.topology!=.graph)returnfalse",
            "if(edge.field_name)|field|if(field.len==0)returnfalse",
        ):
            self.assertIn(guard, ordinary)
        repair = function_flow(source, "advanceIndexRepairIntentOwned")
        replica = repair.split("if(effective_options.replica_local_only){", 1)[1]
        self.assertLess(
            replica.index("self.replicaRepairSourcesComplete("),
            replica.index("checkArtifactRepairActivationOwner("),
        )
        source_page = replica.split("if(source_page){", 1)[1]
        cancellation = (
            "if(effective_options.cancelled())"
            "return.{.repair_id=repair_id,.deferred=true};"
        )
        self.assertTrue(source_page.startswith(cancellation + "if(ordered_sources){"))
        advance = source_page.removeprefix(cancellation).split("return.{", 1)[0]
        self.assertIn("tryself.updateIndexRepairIntentWithBindingEffect(", advance)
        self.assertIn("},.retain,entry.intent.revision)", advance)
        self.assertLess(
            replica.index("checkArtifactRepairActivationOwner("),
            replica.index("if(source_page){"),
        )
        self.assertLess(
            replica.index("if(source_page){"),
            replica.index("self.appendGeneratedEnrichmentsFromStoredDocsPage("),
        )

    def test_quepaxa_context_writes_require_owned_replication(self):
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        table = (ROOT / "antfly/src/data/quepaxa_table.zig").read_text()
        # A QuePaxa process can also have a Raft host. Resolve placement
        # before consulting Raft or issuing a local standalone mutation.
        proposal = function_flow(runtime, "submitContextCommand")
        self.assertLess(
            proposal.index("host.route(group_id)"), proposal.index("batchGroupLocal(")
        )
        self.assertIn("mounted.batchOwned(", proposal)
        self.assertIn("authority!=.quepaxa", proposal)
        self.assertIn("tryself.requireArtifactJournalStandbys(req)", proposal)
        self.assertIn("authority.quepaxa)", proposal)
        self.assertLess(
            proposal.index("if(!command.isInbox())returnerror.ShardWorkChanged;"),
            proposal.index("returnself.submitMountedInbox("),
        )
        admission = function_flow(runtime, "acquireInboxWork")
        self.assertIn(
            "tryantfly.db.types.validateContextDependencyCommand(req);"
            "if(!command.isInbox())returnerror.InvalidBatchRequest;"
            "returnmounted.acquireContextWork(group_id,cancellation);",
            admission,
        )
        self.assertIn(
            "if(command.action!=.invalidate)returnerror.InvalidBatchRequest;", admission
        )
        self.assertIn("ArtifactEffect.requireOrderedGroupSource(req)", admission)
        inbox_delivery = function_flow(runtime, "submitMountedInbox")
        redirect = inbox_delivery.split(
            "acquireInboxWork(mounted,group_id,req,cancellation)catch|err|", 1
        )[1].split("returnmounted.batchOwned(", 1)[0]
        self.assertLess(
            redirect.index("if(err!=error.ShardWorkChanged)returnerr;"),
            redirect.index("mounted.workOwnerHint(group_id)"),
        )
        self.assertIn("dataPeerUriForGroup(self,alloc,group_id,node,", redirect)
        uri = function_flow(runtime, "dataPeerUriForGroup")
        self.assertIn("if(!peers.readable(group_id,node_id))returnnull;", uri)
        self.assertIn(
            "placementReadableWithPeers(snapshot.placement_intents,intent)", uri
        )
        self.assertIn("if(!readable_placement)returnnull;", uri)
        self.assertIn("withInternalServiceAuth(", redirect)
        self.assertIn(".catalog=fence", redirect)
        self.assertIn(".forwards_remaining=0", redirect)
        self.assertIn(".campaign_allowed=false", redirect)
        self.assertIn(
            "returnmounted.batchOwned(alloc,fence,table_name,req,cancellation,token)",
            inbox_delivery,
        )
        self.assertIn(
            "writeRoutedParticipantBatch(self,alloc,.{.catalog=fence}", inbox_delivery
        )
        self.assertIn(
            "remote!=command.isInbox()", function_flow(runtime, "contextPropose")
        )
        self.assertIn(
            "mounted.acquireContextWork(", function_flow(runtime, "contextWork")
        )
        self.assertIn("self.contextWork(", function_flow(runtime, "beginContextWork"))
        self.assertIn(
            "server.contextWork(", function_flow(runtime, "runContextMaintenanceJob")
        )
        for callback in (
            "contextIsLeader",
            "contextArtifactInputsReady",
            "contextRowEvidenceReady",
            "contextInheritedRowsReady",
        ):
            flow = function_flow(runtime, callback)
            self.assertLess(
                flow.index("host.route(group_id)"), flow.index("self.data_raft==null")
            )
        forwarded = function_flow(runtime, "writeForwardedBatch")
        inbox = forwarded.split(
            "if(req.context_dependency!=nullorreq.group_source!=null){", 1
        )[1].split("return{};", 1)[0]
        self.assertIn("tryfence.requireStatementReady()", inbox)
        self.assertIn(
            "forwarding.forwards_remaining!=0orforwarding.campaign_allowed", inbox
        )
        self.assertIn("tryself.requireArtifactJournalStandbys(req)", inbox)
        self.assertLess(
            inbox.index(
                "acquireInboxWork(table_host,group_id,req,bounded.cancellation)"
            ),
            inbox.index("trybounded.ensureActive()"),
        )
        self.assertIn(
            "trybounded.ensureActive();"
            "trytable_host.batchOwned(alloc,fence,table_name,req,bounded.cancellation,token);",
            inbox,
        )
        work = function_flow(table.split("pub fn Mount(", 1)[1], "acquireContextWork")
        # Reuse only an all-voter readiness decision bound to this configuration.
        self.assertIn(
            "observation.assignment.?.contextReady(token.configuration)", work
        )
        self.assertIn(
            "if(!ready)tryquorum.run(.admission,Peer.requireAllCapabilities,", work
        )
        submit = work.index(
            "quorum.run(.admission,Peer.submitSlotBoundAtPrefix,"
            ".{self.peer,observation.prefix,random.int(u64),barrier,"
        )
        self.assertLess(work.index("Peer.requireAllCapabilities"), submit)
        self.assertLess(work.index("Peer.requireDecoderVersion"), submit)
        installed = work[submit:]
        self.assertLess(
            installed.index("quorum.run(.admission,observeWork,"),
            installed.index("self.requireLocalWork(observation)"),
        )
        self.assertIn(
            "if(!token.equals(tryself.requireLocalWork(observation)))", installed
        )
        self.assertIn(
            "raftBatchProtocolVersionForRequest(token.group)<context_protocol",
            installed,
        )
        self.assertIn("if(!ready){token=tryself.commitClaim(", installed)
        self.assertLess(
            installed.index(".context_ready=true,},observation.prefix,quorum,random)"),
            installed.index("self.context_activated.store(true"),
        )
        self.assertIn(
            "trytypes.validateContextDependencyCommand(incoming)",
            function_flow(table, "batchRouted"),
        )

    def test_quepaxa_activation_requires_distinct_successor_signers(self):
        source = (ROOT / "antfly/src/metadata/quepaxa_successor_plan.zig").read_text()
        readiness = source.split("pub const Readiness = struct {", 1)[1]
        verify = function_flow(readiness, "verify")
        # Catalog readers get a cut, not the full receipt list. Keep the
        # quorum and uniqueness checks on the engine's publication path.
        self.assertIn(
            "if(!std.meta.eql(self.ready,tryReadyCut.init(plan,self.ready.cut)))"
            "returnerror.InvalidSuccessorReadiness;",
            verify,
        )
        self.assertIn(
            "if(self.receipts.len<=plan.successor.len/2)"
            "returnerror.IncompleteSuccessorReadiness;",
            verify,
        )
        self.assertIn(
            "for(self.receipts)|*receipt|{"
            "constindex=for(plan.successor,0..)|member,index|{"
            "if(receipt.node_id==member.node_id)breakindex;"
            "}elsereturnerror.InvalidSuccessorReadiness;"
            "if(seen[index])returnerror.InvalidSuccessorReadiness;"
            "seen[index]=true;"
            "tryreceipt.verify(self.ready,plan.successor[index]);",
            verify,
        )

    def test_consensus_placement_checks_enrollment_before_mutation(self):
        store = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        # Carried public keys demonstrate possession. Their authority comes
        # from the catalog at both recording and activation time.
        self.assertIn(
            "constpublic=(tryself.storeRootPqKeyTxn(txn,group,enrolled))orelsereturnfalse;"
            "returnproof.matchesEnrollment(public);",
            function_flow(store, "consensusProofEnrolledTxn"),
        )
        for name, scope in (
            ("verifySuccessorEnrollmentTxn", "plan"),
            ("verifyQuePaxaSplitQuorumTxn", "scope"),
        ):
            flow = function_flow(store, name)
            check = (
                f"if(!tryself.consensusProofEnrolledTxn(txn,{scope}.metadata_group,"
                f"{scope}.metadata_incarnation,member,&receipt.proof))returnfalse;"
            )
            self.assertIn(check, flow)
            if scope == "scope":
                self.assertLess(
                    flow.index(
                        "receipt.verify(scope,role,quorum.cut,member)catchreturnfalse;"
                    ),
                    flow.index(check),
                )
        remove = "tryself.applyPlacementRemoveIfVersionTxn("
        for name, checks, mutation in (
            (
                "recordQuePaxaSuccessorReadinessTxn",
                (
                    "evidence.verify(plan.value)catchreturn;"
                    "if(!tryself.verifySuccessorEnrollmentTxn(txn,plan.value,evidence))return;"
                ),
                "trytxn.put(",
            ),
            (
                "activateQuePaxaSuccessorTxn",
                (
                    "evidence.value.verify(plan)catchreturn;"
                    "if(!tryself.verifySuccessorEnrollmentTxn(txn,plan,evidence.value))return;"
                ),
                remove,
            ),
            (
                "nativeReturnLedgerTxn",
                "native_return_cutover.readiness.verifyAll(plan,scope,enrolled,command.ready)catchreturnfalse;",
                remove,
            ),
        ):
            with self.subTest(name=name):
                flow = function_flow(store, name)
                self.assertLess(flow.index(checks), flow.index(mutation))
                if name == "nativeReturnLedgerTxn":
                    lookup = function_flow(store, "nativeReturnDestinationTxn")
                    steps = (
                        "self.storeRootEnrollmentTxn(",
                        "self.storeRootPqKeyTxn(txn,scope.metadata_group,registered)",
                        "if(receipt)|signed|{if(!signed.proof.matchesEnrollment(verifier))returnnull;",
                        ".pq_key_id=registered.pq_key_id,",
                    )
                    offsets = [lookup.index(step) for step in steps]
                    self.assertEqual(offsets, sorted(offsets))
                    self.assertLess(
                        flow.index(
                            "self.nativeReturnDestinationTxn(txn,command,table.placement_role,store,receipt)"
                        ),
                        flow.index(checks),
                    )
                    selected = function_flow(store, "nativeReturnTargetsReadyTxn")
                    self.assertLess(
                        selected.index("self.nativeReturnDestinationTxn("),
                        selected.index("if(seen[index])returnfalse;"),
                    )
                    self.assertIn(
                        "native_return_cutover.readiness.verifyDestinations(",
                        selected,
                    )

    def test_native_return_mutually_excludes_repairs_until_verified_publication(self):
        src = ROOT / "antfly/src"
        physical = (src / "metadata/storage/apply_store.zig").read_text()
        for method, observe in (
            ("applyNativeReturnCutoverTxn", "bytes,false)"),
            ("nativeReturnReservationDigest", "bytes,true)"),
        ):
            with self.subTest(method=method):
                code = function_flow(physical, method)
                self.assertIn("self.nativeReturnLedgerTxn(", code)
                self.assertIn(observe, code)
        ledger = function_flow(physical, "nativeReturnLedgerTxn")
        for step in (
            "quepaxaSuccessorPlanKey(",
            "command.completesReservation(",
            "verifySuccessorEnrollmentTxn(",
            "loadTableTransitionFenceTxn(",
            "restoreStagingLocksTableTxn(",
            "loadPlacementVersionFenceTxn(",
            "tableHasPendingQuePaxaSuccessorTxn(",
        ):
            self.assertLess(
                ledger.index(step), ledger.index("trytxn.put(pending_key,bytes)")
            )
        self.assertLess(
            ledger.index("readiness.verifyAll("),
            ledger.index("trytxn.delete(pending_key)"),
        )
        self.assertIn(
            "nativeReturnReservationKey(",
            function_flow(physical, "successorPlacementVersionsTxn"),
        )
        snapshot = function_flow(physical, "checkSnapshotEnrollmentRows")
        self.assertIn("nativeReturnReservationPrefixForGroup(", snapshot)
        self.assertIn("final.value.completesReservation(", snapshot)
        runtime = function_flow(
            (src / "data/runtime.zig").read_text(), "executeNativeReturnSource"
        )
        order = [
            "try@import(",
            ".sourceMembership(",
            ".reservationDigest(",
            ".required_native_return=required",
            "tryPreflight.requireReservation(",
            "mounted.controlReturnSource(",
        ]
        gates = [runtime.index(step) for step in order]
        self.assertEqual(gates, sorted(gates))
        source = (src / "replication/return_source_control.zig").read_text()
        control = function_flow(source, "execute")
        self.assertLess(
            control.index("trymembership.check("),
            control.index("trypeer.sealApprovedRaftReturn("),
        )
        identity = function_flow(
            source.split("pub const Membership = struct", 1)[1], "check"
        )
        self.assertIn("cfg.snapshot_base!=null", identity)
        self.assertIn("trycheckpoint.raftReturnProtected()", identity)
        self.assertIn("trypeer.log.prefixHash(approved.index)", identity)

    def test_managed_cohort_admission_and_recovery_require_every_voter_pin(self):
        root = ROOT / "antfly/src/metadata"
        records = (root / "managed_replica_cohort.zig").read_text()
        self.assertIn(
            "pins.getOrPutAssumeCapacity(replica.activation_key_id).found_existing",
            function_flow(records, "validate"),
        )
        self.assertIn(
            "proofs.Family.cohort.bind(public,&self.mldsa87)",
            function_flow(records, "verifyPq"),
        )
        for name, arguments in (
            ("sign", "identity,pq.key_id"),
            ("verify", "self.identity,self.activation_key_id"),
            ("verifyPq", "self.identity,self.activation_key_id"),
        ):
            self.assertIn(
                f"tryrequireActivationPin({arguments});", function_flow(records, name)
            )
        reads = (root / "managed_table_file.zig").read_text()
        self.assertIn(
            "proofs.Family.read.require(public,&request.mldsa87)",
            function_flow(reads, "verifyRead"),
        )
        store = (root / "storage/apply_store.zig").read_text()
        replay = function_flow(store, "verifyRetainedCohortProofs")
        self.assertIn("for(plan.replicas)|*replica|", replay)
        self.assertIn("retainedRootVerifier(a,reader,group,replica.identity)", replay)
        self.assertIn("tryreplica.verifyPq(plan.scope,verifier);", replay)
        for name in (
            "applyManagedReplicaCohortTxn",
            "verifyManagedCohortRecord",
            "retainedManagedCohort",
        ):
            self.assertIn("verifyRetainedCohortProofs(", function_flow(store, name))

    def test_detached_admission_requires_both_inputs_for_every_family(self):
        root = ROOT / "antfly/src/metadata"
        codec = (root / "detached_proof.zig").read_text()
        # The wire representation must never select a historical policy.
        for suffix in ("", "Slice"):
            flow = function_flow(codec, "admit" + suffix)
            self.assertTrue(
                flow.endswith(
                    "!Evidence{if(public)|key|returntryself.require"
                    + suffix
                    + "(key,encoded);returnerror.Forbidden;}"
                ),
                flow,
            )
        self.assertTrue(
            function_flow(codec, "require").endswith(
                "{if(encoded.*)|*signature|returnself.bind(public,signature);returnerror.Forbidden;}"
            )
        )
        self.assertIn(
            "returnself.bind(public,tryrequiredBytes(encoded));",
            function_flow(codec, "requireSlice"),
        )
        self.assertIn(
            "constbytes=encodedorelsereturnerror.Forbidden;",
            function_flow(codec, "requiredBytes"),
        )
        # Every retained schema receipt uses the original enrolled verifier.
        retained = (root / "schema_validation/retained.zig").read_text()
        self.assertIn(
            "if(receipt.schema_validation_mldsa87==null)returnerror.InvalidCatalogRecord;",
            function_flow(retained, "verifyReceipt"),
        )
        self.assertIn(
            "constpublic=tryhybrid.retainedRootVerifier(a,reader,group,receipt.proof.identity);"
            "receipt.verifyCountersignature(a,public)",
            function_flow(retained, "verifyReceipt"),
        )

    def test_managed_installations_always_bind_the_enrolled_verifier(self):
        root = ROOT / "antfly/src/metadata"
        managed = (root / "managed_table_file.zig").read_text()
        self.assertIn(
            "tryself.root.verify(digest);"
            "constevidence=proofs.Family.install.bind(publicorelsereturnerror.Forbidden,&self.mldsa87);"
            "tryevidence.verify(&tryself.root.commitment(digest));",
            function_flow(managed, "verifyEnrollment"),
        )
        offer = managed.split("pub const ReservationOffer = struct", 1)[1]
        self.assertIn(
            "proofs.Family.offer.bind(publicorelsereturnerror.Forbidden,&self.mldsa87)",
            function_flow(offer, "verifyEnrollment"),
        )
        self.assertIn(
            "tryack.countersign(pq);returnack;", function_flow(managed, "fromOwner")
        )
        self.assertIn(
            "tryrotation.requireHybridProofs();",
            function_flow(managed, "verifyRotationState"),
        )
        command = function_flow(managed, "validateCommand")
        for signature in ("offer.mldsa87", "ack.installed.mldsa87"):
            self.assertIn(f"tryproofs.validateSignatureEncoding(&{signature})", command)
        self.assertIn("trystate.requireHybridProofs();", command)
        stored = function_flow(managed, "validateStored")
        self.assertLess(
            stored.index("tryproofs.validateSignatureEncoding(&ack.mldsa87);"),
            stored.index("tryack.root.verify("),
        )
        store = (root / "storage/apply_store.zig").read_text()
        self.assertIn(
            "constverifier=tryself.storeRootPqKeyTxn(txn,group_id,enrolled);"
            "trycommand.acknowledge.installed.verifyEnrollment(verifier);",
            function_flow(store, "checkManagedTableFileTxn"),
        )

        self.assertIn(
            "entry.installed.?.verifyEnrollment(",
            function_flow(store, "verifyManagedLiveFile"),
        )
        self.assertIn(
            "if(entry.installed)|*ack|{"
            "constpublic=tryhybrid.retainedRootVerifier(a,reader,group,identity);"
            "tryack.verifyEnrollment(public);tryentry.verifyHybridRotationProofs(a,public);"
            "}else{_=tryhybrid.retainedEnrollment(a,reader,group,identity);}",
            function_flow(store, "verifyManagedFileRecord"),
        )
        self.assertIn(
            "self.installedorelsereturnerror.StoreRootEnrollmentChanged;",
            function_flow(managed, "validateRotation"),
        )

    def test_native_recovery_binding_uses_one_request_across_clock_domains(self):
        src = ROOT / "antfly/src"
        runtime = (src / "data/runtime.zig").read_text()
        # The storage executor is outside the catalog clock domain.
        self.assertNotRegex(runtime, r"\.sqlRelationBinding\s*\(")
        check = function_flow(runtime, "checkNativeInitialChild")
        self.assertIn(".systemCatalog(a,context,", check)
        self.assertIn(
            ".sqlRelationBindingForRequest(a,.{.retired_group=group},context)", check
        )
        self.assertEqual(check.count(".deadline_ns="), 1)
        catalog = (src / "api/table_catalog.zig").read_text()
        crossing = function_flow(catalog, "sqlRelationBindingForRequest")
        self.assertIn("context.ensureActive()", crossing)
        self.assertIn("self.requestBudget(context).deadline_ns", crossing)
        budget = function_flow(catalog, "requestBudget")
        self.assertIn(
            "returnself.translateBudget(.{.deadline_ns=context.deadline_ns,"
            ".io=context.deadline_io,.cancellation=context.cancellation})",
            budget,
        )
        translation = function_flow(catalog, "translateBudget")
        self.assertIn("self.budget(self.deadlineFrom(source))", translation)
        self.assertIn("translated.cancellation=source.cancellation;", translation)
        self.assertIn("returntranslated;", translation)

    def test_native_recovery_routes_do_not_use_metadata_issuer_addresses(self):
        api = ROOT / "antfly/src/api"
        for path, method, resolver in (
            ("http_server.zig", "dispatchRestoreOwner", "nativeOwnerDataUri"),
            ("sql/session/data_locks.zig", "nativeRoute", "nativeOwnerDataUri"),
            ("table_router.zig", "nativeGroupRoute", "nativeOwnerUri"),
            ("table_router.zig", "resolveCapturedGroupRoute", "nativeOwnerUri"),
        ):
            with self.subTest(method=method):
                flow = function_flow((api / path).read_text(), method)
                self.assertNotIn(".nodeBaseUri(", flow)
                self.assertIn("." + resolver + "(", flow)
                self.assertIn(".owner_store_id", flow)

        router = (api / "table_router.zig").read_text()
        owner = function_flow(router, "nativeOwnerUri")
        self.assertNotIn(".nodeBaseUri(", owner)
        self.assertIn("tryroutingSnapshot(catalog,self.budget)", owner)
        snapshot = function_flow(router, "routingSnapshot")
        before, after = snapshot.split(
            "trycatalog.adminSnapshotWithBudget(catalogBudget(catalog,budget))"
        )
        self.assertIn("trybudget.check();", before)
        self.assertIn("errdefercatalog.freeAdminSnapshot(&snapshot);", after)
        self.assertLess(
            after.index("trybudget.check();"), after.index("returnsnapshot;")
        )
        budget = function_flow(router, "catalogBudget")
        self.assertIn("catalog.budget(catalog.deadlineFrom(route.clock))", budget)
        self.assertIn(
            "budget.cancellation=route.clock.cancellation;"
            "if(route.cancellation)|token|{if(token.ptr!=null)budget.cancellation=token;}",
            budget,
        )
        self.assertIn(
            "storeForStoreId(snapshot.stores,store_id)orelsereturnnull", owner
        )
        self.assertIn("if(!storeUsableForRemoteWrites(store))returnnull", owner)
        self.assertIn(
            "metadata_api.nativeOwnerDataUri(alloc,snapshot.stores,node_id,store_id)",
            owner,
        )

    def test_store_root_cli_always_prepares_hybrid_enrollment(self):
        root = ROOT / "antfly/src"
        proof = function_flow(
            (root / "cmd/cli/internal.zig").read_text(), "storeRootProof"
        )
        self.assertIn(
            ".encodePqReplacementAlloc(allocator,identity,signing,pq,replaces)", proof
        )
        encoder = function_flow(
            (root / "api/store_root_enrollment_http.zig").read_text(),
            "encodePqReplacementAlloc",
        )
        self.assertIn(
            "proof.signWithReplacement(identity,legacy,&pq,replaces)", encoder
        )
        self.assertNotIn(".Request.sign(", proof)
        self.assertNotIn(".encodeAlloc(", proof)
        mutation = function_flow(
            (root / "metadata/catalog_store_root.zig").read_text(), "storeRootMutation"
        )
        self.assertLess(
            mutation.index("input.store_root_enroll.mldsa87==null"),
            mutation.index("activateStoreRootProofDecoders("),
        )
        dispatch = function_flow(
            (root / "system_catalog/dispatch.zig").read_text(), "prepare"
        )
        self.assertIn(
            "if(proof.mldsa87==null)returnerror.InvalidStoreRootEnrollment;"
            "tryproof.validate();"
            "trysession.ensureSubmissionDecoder(request,ProofPolicy.sql_binding.version());",
            dispatch,
        )
        self.assertIn(
            "if(input==.store_root_enrollandinput.store_root_enroll.mldsa87==null)"
            "returnctx.status(400).text(",
            function_flow((root / "metadata/catalog_rpc.zig").read_text(), "serve"),
        )

    def test_native_restore_requires_enrollment_before_opening_owner(self):
        root = ROOT / "antfly/src"
        signing = function_flow(
            (root / "api/kernel_owner_source.zig").read_text(),
            "attestNativeRestoreAcceptance",
        )
        self.assertLess(
            signing.index("captured.native_restore_pq_key_idorelsereturn"),
            signing.index("self.acquireDescriptorWithMode("),
        )
        self.assertIn("tryresult.countersign(&pq,key_id)", signing)
        admission = function_flow(
            (root / "metadata/storage/apply_store.zig").read_text(),
            "requireNativeRestoreRootEvidenceTxn",
        )
        self.assertLess(
            admission.index("tryself.requireNativeRestoreMldsa87Txn("),
            admission.index("self.storeRootPqKeyTxn("),
        )
        self.assertLess(
            admission.index("tryaccepted.verifyPq(public);"),
            admission.index("trytxn.put("),
        )
        metadata = root / "metadata"
        for path, required in (
            ("native_restore_acceptance.zig", "self.native_restore_mldsa87==null"),
            ("sql/relation_lifecycle/attestation.zig", "self.version!=2"),
        ):
            with self.subTest(path=path):
                retained = function_flow(
                    (metadata / path).read_text(), "verifyRetainedPq"
                )
                self.assertLess(
                    retained.index(required), retained.index(".lookupEnrollment(")
                )
                self.assertLess(
                    retained.index(".lookupVerifier("),
                    retained.index("tryself.verifyPq("),
                )
                self.assertNotIn("return;", retained)

    def test_native_restore_requires_hybrid_on_submission_replay_and_reopen(self):
        root = ROOT / "antfly/src"
        staging = (root / "metadata/restore_staging.zig").read_text()
        self.assertNotIn("max_legacy_native_receipt_bytes", staging)
        self.assertIn("tryparseCommand(", function_flow(staging, "parseSubmission"))
        self.assertIn(
            "tryparsed.value.validateWithCatalog(",
            function_flow(staging, "parseCommandWithCatalog"),
        )
        self.assertIn(
            "tryreceipt.validateNative();",
            function_flow(staging, "validateWithCatalog"),
        )
        receipt = staging.split("pub const OwnerReceipt = struct", 1)[1]
        for method in ("encodeDurable", "decodeNative"):
            with self.subTest(method=method):
                self.assertIn(".validateNative();", function_flow(receipt, method))
        check = function_flow(receipt, "validateNative")
        self.assertLess(
            check.index("accepted.native_restore_mldsa87==null"),
            check.index("tryaccepted.completionDigest()"),
        )
        for path, name, write in (
            (
                "metadata/restore_coordinator_control.zig",
                "applyInner",
                "session.commitConditional(svc,request,.{.apply_restore_staging=command_json})",
            ),
            (
                "standalone/runtime.zig",
                "applyRestoreStaging",
                "applyStandaloneCommand(",
            ),
        ):
            with self.subTest(path=path):
                flow = function_flow((root / path).read_text(), name)
                self.assertLess(flow.index(".parseSubmission("), flow.index(write))
        replay = function_flow(
            (root / "metadata/storage/apply_store.zig").read_text(),
            "applyRestoreStagingWithCatalogTxn",
        )
        self.assertIn("restore_staging.parseCommand(", replay)

    def test_raw_proof_adapters_require_review_at_each_owner(self):
        source = """
            const Family = @import("detached_proof.zig").Family;
            const Alias = Family;
            const issue = @field(Alias, "signWithVerifier");
            fn publish() error{Refused}!void {
                const nested = struct {
                    fn inspect() !void {
                        const check = Alias.verifyRaw;
                        try check(family, public, hash(a, b), signature);
                    }
                };
                _ = try family(purpose).signRaw(root, &digest());
                _ = try @field(family, "signRaw",)(root, message);
                _ = Alias.@"signWithVerifier";
                _ = try decodeSignature(signature);
            }
            fn replay() !void {
                try @field(receipt.family, "verifyRaw")(public, msg, sig);
                try verifyRaw(public, msg, sig);
                register(codec.decodeSignature);
            }
            fn signRaw() void {}
            test "fixture" { try alias.verifyRaw(public, msg, sig); }
        """
        self.assertEqual(
            list(raw_proof_operations(source)),
            [
                "signWithVerifier:<module>",
                "verifyRaw:inspect",
                "signRaw:publish",
                "signRaw:publish",
                "signWithVerifier:publish",
                "decodeSignature:publish",
                "verifyRaw:replay",
                "verifyRaw:replay",
                "decodeSignature:replay",
            ],
        )

    def test_literal_fields_use_the_same_proof_policy_as_direct_calls(self):
        source = """
            fn accept() !void {
                try @field(receipt, "verifyPq")(key, signature);
                try @field(keys, "verifyPq")(key, digest(a, b), ctx, signature);
                const sign = @field(root, "signWithPublic",);
                try @field(pair, "signWithContext")(msg, null, ctx);
                try @field(keys, "verifyPinnedPq")(pin, key, msg, ctx, sig);
            }
        """
        self.assertEqual(
            list(raw_proof_operations(source)),
            ["verifyPq", "signWithPublic", "signWithContext", "verifyPinnedPq"],
        )

    def test_proof_guard_handles_nested_transcripts_aliases_and_fixtures(self):
        source = """
            test "fixture" { try pair.signWithContext(msg, null, ctx); }
            fn accept() !void {
                try receipt.verifyPq(lookup(a, b, c, d), sig,);
                const verify = keys.verifyPq;
                try keys.verifyPq(key, digest(a, b), ctx, sig,);
                const ctx = "antfly/new/mldsa87/v1";
                try pair.signWithContext(msg, null, ctx);
                try root.signWithPublic(msg, ctx, public);
            }
        """
        self.assertEqual(
            list(raw_proof_operations(source)),
            ["verifyPq", "verifyPq", "domain", "signWithContext", "signWithPublic"],
        )

    def test_metadata_verifier_rows_are_owned_by_enrollment_and_proof_readers(self):
        # Only enrollment writes, optional-row consistency checks and the
        # shared verifier reader should address the physical key directly.
        root = ROOT / "antfly/src/metadata"
        direct = []
        fixtures = {
            "testIndexAckActivation",
            "runOwnerAcks",  # Removes one historical verifier after cold reopen.
            "testTerminalReopen",
            "testRetainedCancellation",
            "testArchiveAcceptance",
        }
        for path in root.rglob("*.zig"):
            source = path.read_text()
            if "pqKey" not in source:
                continue
            ts = tokens(source)
            pairs = delimiter_pairs(ts)
            # Only the compile-time test arm may seed a historical verifier.
            # Keep scanning the production declarations in the same files.
            test_block = [
                t.value
                for t in tokens(
                    'pub const testing = if (@import("builtin").is_test) struct {'
                )
            ]
            skip = -1
            functions = []
            for i, token in enumerate(ts):
                if i <= skip:
                    continue
                while functions and functions[-1][0] < i:
                    functions.pop()
                if (
                    token.value == "pub"
                    and path.name
                    in {"managed_successor_files.zig", "managed_successor_archive.zig"}
                    and [t.value for t in ts[i : i + len(test_block)]] == test_block
                ):
                    skip = pairs[i + len(test_block) - 1]
                    continue
                # Local adapters can declare nested functions. Restore the
                # enclosing owner after their bodies, and ignore fn types.
                named = token.value == "fn" and ts[i + 1].value != "("
                if named or token.value == "test":
                    start = pairs[i + 2] + 1 if named else i + 1
                    body = next(
                        j for j in range(start, len(ts)) if ts[j].value in {"{", ";"}
                    )
                    if ts[body].value == ";":
                        continue
                    if not named or ts[i + 1].value in fixtures:
                        skip = pairs[body]
                    else:
                        functions.append((pairs[body], ts[i + 1].value))
                if token.value == "pqKey" and i and ts[i - 1].value == ".":
                    owner = functions[-1][1] if functions else None
                    direct.append((path.relative_to(root).as_posix(), owner))
        self.assertCountEqual(
            direct,
            [
                ("hybrid_proof.zig", "lookupVerifier"),
                ("storage/apply_store.zig", "enrolledKeyRowTxn"),
                ("storage/apply_store.zig", "persistRootEnrollmentTxn"),
                ("storage/apply_store.zig", "validateSnapshotRootEnrollment"),
                ("storage/apply_store.zig", "exerciseManagedCheckpointArchive"),
                ("storage/apply_store.zig", "testIndexClaimActivation"),
                ("storage/apply_store.zig", "expectReturnTargetPreflight"),
                ("sql/relation_lifecycle/recovery_store.zig", "testRetainedLossProof"),
                ("schema_validation/ledger.zig", "enrollRoot"),
                ("schema_validation/ledger.zig", "testBootstrapRootRecovery"),
            ],
        )

    def test_native_loss_and_retirement_signers_are_test_only(self):
        for path, helper in (
            ("metadata/storage/apply_store.zig", "exerciseNativeSettlement"),
            ("api/kernel_owner_source.zig", "exerciseNativeRetirement"),
            (
                "metadata/sql/relation_lifecycle/recovery_store.zig",
                "testRetainedLossProof",
            ),
        ):
            with self.subTest(helper=helper):
                source = (ROOT / "antfly/src" / path).read_text()
                body = function_flow(source, helper)
                guard = body.index('if(!@import("builtin").is_test)@compileError(')
                self.assertLess(guard, body.index(".sign("))
                if helper == "testRetainedLossProof":
                    self.assertLess(
                        body.index("before.signHybrid(root,&pq)"),
                        body.index("before.proofKey("),
                    )

    def test_public_verifier_recovery_shares_the_read_only_merge(self):
        source = (ROOT / "antfly/src/metadata/verifier_archive.zig").read_text()
        preview = function_flow(source, "verify")
        publish = function_flow(source, "run")
        reader = function_flow(source, "process")
        merge = function_flow(source, "transform")
        self.assertIn("DigestWriter", preview)
        self.assertIn("process(", preview)
        self.assertLess(publish.index("process("), publish.index(".renamePreserve("))
        self.assertIn("transform(", reader)
        for step in (preview, reader, merge):
            for mutation in ("createFile", "deleteFile", "rename", "writeFile"):
                self.assertNotIn("." + mutation + "(", step)
        # Public bytes must pass the normal enrollment binding, and neither
        # path may infer authority from an active store or an activation row.
        self.assertIn("hybrid.enrolledKey(", function_flow(source, "consume"))
        self.assertNotIn("loadStoreHeaderTxn(", merge)
        self.assertNotIn(
            "native_restore_pq_required_suffix", function_flow(source, "parent")
        )

    def test_historical_claims_preserve_the_original_physical_identity(self):
        root = ROOT / "antfly/src/metadata"
        enrollment = (root / "store_root_enrollment.zig").read_text()
        # The v0.3.12 claim omits pq_key_id. It still binds every other
        # identity field, including the original root and classical key.
        self.assertTrue(
            function_flow(enrollment, "legacy").endswith(
                "{varresult=self;result.pq_key_id=null;returnresult;}"
            )
        )
        self.assertTrue(
            function_flow(enrollment, "matchesClaim").endswith(
                "{returnstd.meta.eql(self.legacy(),claim.legacy())and"
                "(claim.pq_key_id==nullorstd.meta.eql(self.pq_key_id,claim.pq_key_id));}"
            )
        )
        self.assertTrue(
            function_flow(enrollment, "confirmedIdentity").endswith(
                "{constconfirmed=trydecodeRecord(a,bytes);"
                "if(!confirmed.matchesClaim(self))returnerror.StoreRootEnrollmentChanged;"
                "returnconfirmed;}"
            )
        )
        policy = (root / "hybrid_proof.zig").read_text()
        lookup = function_flow(policy, "lookupEnrollment")
        self.assertIn(
            "reader.get(tryenrollment.key(&buf,group,claim.store_id,claim.root_incarnation))",
            lookup,
        )
        self.assertTrue(lookup.endswith("returnclaim.confirmedIdentity(a,raw);}"))
        self.assertIn(
            "error.NotFound,error.StoreRootEnrollmentChanged=>returnerror.InvalidCatalogRecord,",
            function_flow(policy, "retainedEnrollment"),
        )

    def test_classical_fk_ack_only_observes_existing_terminal_work(self):
        root = ROOT / "antfly/src/metadata"
        ack = (root / "fk_initial_retirement_ack.zig").read_text()
        flow = function_flow(ack, "validate")
        # The signed v0.3.12 receipt can only observe work already acknowledged
        # by both indexes. No path from the classical verifier can publish it.
        terminal = flow.index("if(group_work.ackedandsigned.mldsa87==null){")
        for check in (
            "if(!std.meta.eql(group_work,store_work))returnerror.InitialFkRetirementWorkChanged;",
            "trycontract.requireExactWork(ticket,group_work,metadata_cluster,publication.revision);",
            "trycontract.requireCurrentReporter(signed.receipt,current.reporter);",
        ):
            self.assertLess(flow.index(check), terminal)
        self.assertEqual(
            flow[terminal:],
            "if(group_work.ackedandsigned.mldsa87==null){"
            "trysigned.verifyRetainedClassical(current.public_key);return.already_acked;}"
            "trysigned.verifyEnrolled(current.public_key,current.pq_public_keyorelsereturnerror.InvalidInitialFkRetirementSignature);"
            "returnif(group_work.acked).already_ackedelse.newly_acked;}",
        )
        store = (root / "storage/apply_store.zig").read_text()
        self.assertIn(
            "constack_verifier=tryself.requiredOwnerVerifierTxn(&txn,group_id,identity,.initial_fk_retirement);",
            function_flow(store, "storeRootControlJson"),
        )
        current = function_flow(store, "requiredOwnerVerifierTxn")
        self.assertLess(
            current.index("requireTopologyActivationTxn(txn,group,policy.version())"),
            current.index("self.storeRootEnrollmentTxn(txn,group,identity)"),
        )
        self.assertTrue(
            current.endswith(
                "return(tryenrolledKeyRowTxn(txn,group,enrolled))orelsereturnerror.StoreRootEnrollmentChanged;}"
            )
        )

    def test_released_fk_ack_retry_never_enters_consensus(self):
        root = ROOT / "antfly/src"
        submit = function_flow(
            (root / "metadata/catalog_store_root.zig").read_text(), "storeRootMutation"
        )
        # Historical completion is an authenticated status read. Preflight
        # must also reject it if a future caller omits this early return.
        observation = (
            "if(!enrollandinput.fk_initial_retirement_ack.signed.mldsa87==null){"
            "tryinput.fk_initial_retirement_ack.validate(svc.metadata_group_id);"
            "constobserver=trySession.readConsistent(svc,context);"
            "returnobserver.storeRootControlJson(alloc,svc.metadata_group_id,"
            ".{.ack_status=input.fk_initial_retirement_ack});}"
        )
        for effect in (
            "activateStoreRootProofDecoders(",
            "ensureTableTopologyProtocolReadyWithContext(",
            "submit(svc,alloc,context,",
        ):
            self.assertLess(submit.index(observation), submit.index(effect))
        self.assertIn(
            "constrequired=if(enroll)protocol.pq_store_root_version"
            "elseProofPolicy.initial_fk_retirement.version();",
            submit,
        )
        control = function_flow(
            (root / "metadata/storage/apply_store.zig").read_text(),
            "storeRootControlJson",
        )
        self.assertIn(
            "if(control==.preflight_ackandrequest.signed.mldsa87==null)"
            "returnerror.InvalidInitialFkRetirementSignature;"
            "if(control==.ack_statusanddisposition!=.already_acked)"
            "returnerror.MetadataMutationOutcomeUnknown;",
            control,
        )

    def test_retained_proofs_authenticate_the_original_enrollment(self):
        root = ROOT / "antfly/src/metadata"
        shared = function_flow(
            (root / "hybrid_proof.zig").read_text(), "retainedRootVerifier"
        )
        self.assertLess(
            shared.index("retainedEnrollment("), shared.index("retainedVerifier(")
        )
        store = (root / "storage/apply_store.zig").read_text()
        schema = (root / "schema_validation/retained.zig").read_text()
        for source, name, resolver in (
            (store, "verifyRetainedCohortProofs", ".retainedRootVerifier("),
            (store, "verifyManagedFileRecord", ".retainedRootVerifier("),
            (schema, "verifyReceipt", ".retainedRootVerifier("),
        ):
            flow = function_flow(source, name)
            self.assertIn(resolver, flow)
            self.assertNotIn("loadStoreHeaderTxn(", flow)
            self.assertNotIn("store_root_enrollment.key(", flow)

    def test_managed_placement_decisions_authenticate_the_full_cohort(self):
        store = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        for name in (
            "retainedManagedCohort",
            "verifyManagedEnrollment",
            "applyManagedReplicaCohortTxn",
        ):
            with self.subTest(name=name):
                self.assertIn("verifyRetainedCohortProofs(", function_flow(store, name))
        for name in (
            "managedFileOfferAssignment",
            "managedCohortFileWorkJson",
            "planManagedCheckpointRollout",
            "applyManagedCheckpointRolloutTxn",
        ):
            with self.subTest(name=name):
                flow = function_flow(store, name)
                self.assertIn("retainedManagedCohort(", flow)
                self.assertNotIn("managed_cohort.checked(", flow)
        live = function_flow(store, "verifyManagedLiveFile")
        self.assertLess(
            live.index(".retainedRootVerifier("), live.index(".verifyEnrollment(")
        )
        self.assertIn(".verifyHybridRotationProofs(", live)

    def test_checkpoint_floor_recovery_binds_the_authenticated_cohort(self):
        root = ROOT / "antfly/src/metadata"
        policy = (root / "managed_checkpoint_policy.zig").read_text()
        admission = function_flow(policy, "validateSnapshotRow")
        self.assertIn("decodeSnapshotRow(", admission)
        self.assertIn(
            "cohort.key(&buf,metadata_group,current.scope.data_group)", admission
        )
        self.assertIn("cohort.durableDigest(bytes)", admission)
        store = (root / "storage/apply_store.zig").read_text()
        for name in (
            "applyHotStandbyChunk",
            "validateStandbyCheckpointPolicies",
            "validateSnapshotForInstall",
        ):
            with self.subTest(name=name):
                self.assertIn(
                    "checkpoint_policy.validateSnapshotRow(", function_flow(store, name)
                )
        self.assertIn(
            "tryvalidateSnapshotForInstall(alloc,group_id,rows,cancelled,",
            function_flow(store, "validateMetadataSnapshotRowsCancelable"),
        )

    def test_index_publication_reads_require_historical_enrollment(self):
        root = ROOT / "antfly/src/metadata"
        publication = (root / "relational_index/publication.zig").read_text()
        point = function_flow(publication, "readRetainedProof")
        self.assertLess(
            point.index("storedProof("), point.index(".retainedRootVerifier(")
        )
        self.assertLess(
            point.index(".retainedRootVerifier("), point.index(".requireVerifier(")
        )
        self.assertNotIn("pub fn storedProof(alloc:", publication)
        store = (root / "storage/apply_store.zig").read_text()
        for name in (
            "prepareRelationalIndexOwnerAckTxn",
            "verifyRelationalIndexCancellationReleaseTxn",
            "verifyRelationalIndexCancellationTxn",
            "verifyRelationalIndexInstallationTxn",
            "verifyRelationalIndexReleaseTxn",
            "relationalIndexOwnerAckStatusJson",
            "relationalIndexOwnerDecisionJson",
        ):
            with self.subTest(name=name):
                flow = function_flow(store, name)
                self.assertIn("index_publication.readRetainedProof(", flow)
                self.assertNotIn("StoredProof.decode(", flow)

    def test_native_readiness_and_restore_use_confirmed_enrollment(self):
        root = ROOT / "antfly/src/metadata"
        for module, name in (
            ("native_primary_readiness", "confirmedVerifier"),
            ("native_restore_acceptance", "verifyRetainedPq"),
        ):
            with self.subTest(module=module):
                flow = function_flow((root / f"{module}.zig").read_text(), name)
                self.assertNotIn("enrollment.key(", flow)
                self.assertLess(
                    flow.index("confirmed=proofs.lookupEnrollment("),
                    flow.index("proofs.lookupVerifier(reader,group,confirmed)"),
                )

    def test_native_publication_requires_both_signers_before_exposing_a_ref(self):
        root = ROOT / "antfly/src"
        writer = (root / "api/native_backup_repository.zig").read_text()
        publish = function_flow(writer, "publish")
        self.assertNotIn("signers: ?ManifestSigners", writer)
        self.assertLess(
            publish.index(".requireSigning("), publish.index("transfer.createScratch(")
        )
        self.assertLess(
            publish.index("repository.attestPublication("),
            publish.index("repository.finishPublication("),
        )
        self.assertNotIn("if(self.signers)", publish)
        signers = (root / "storage/native_backup_signers.zig").read_text()
        self.assertIn(
            "configuredorelsereturnerror.NativeBackupManifestSigningRequired",
            function_flow(signers, "requireSigning"),
        )
        inputs = (root / "api/restore_job_inputs.zig").read_text()
        self.assertNotIn("manifest_policy: ?", inputs)
        self.assertNotIn("signed_native_backup_job_version", inputs)

    def test_signed_restore_uses_the_admitted_policy_through_recovery(self):
        root = ROOT / "antfly/src"

        def flow(path, name):
            return function_flow((root / path).read_text(), name)

        source = "api/native_backup_recovery.zig"
        self.assertIn(
            ".manifest_policy=snapshot.manifest_pin.policyorelsereturnerror.NativeRestoreManifestRequired",
            flow(source, "pinResolvedSnapshot"),
        )
        for operation in ("prepare", "pinSource"):
            with self.subTest(operation=operation):
                entry = flow(source, operation)
                self.assertLess(
                    entry.index("error.NativeRestoreManifestRequired"),
                    entry.index("repository.resolveSnapshot("),
                )
        request = flow("api/restore_jobs.zig", "requestFingerprintAlloc")
        view = flow("api/http_server.zig", "restoreJobViewFromStateAlloc")
        self.assertIn("if(state.native_backup)|pin|pin.manifest_policyelsenull", view)
        for field in (
            "repository_id",
            "generation",
            "mldsa_key_sha256",
            "slhdsa_key_sha256",
        ):
            with self.subTest(field=field):
                self.assertIn("policy." + field, request)
                self.assertIn("policy." + field, view)
        prepare = flow(source, "preparePinned")
        self.assertLess(
            prepare.index("repository.resolvePinnedManifest("),
            prepare.index(".policy=source_pin.manifest_policy"),
        )
        pinned = flow("storage/backup_repository.zig", "resolvePinnedManifest")
        self.assertLess(
            pinned.index("if(!std.meta.eql(required,authentication.policy.pin()))"),
            pinned.index("returnresolvePinnedManifestWithAccess("),
        )

    def test_retained_verifier_requires_the_historical_key_for_hybrid_records(self):
        root = ROOT / "antfly/src/metadata"
        source = (root / "hybrid_proof.zig").read_text()
        retained = function_flow(source, "retainedVerifier")
        # Neither the public entry point nor the key lookup may be
        # switched to a classical result by a caller or a missing row.
        self.assertNotIn("pub fn retainedVerifier(", source)
        for flow in (retained, function_flow(source, "retainedRootVerifier")):
            self.assertIn(")!*constkeys.PqPublicKey{", flow)
            self.assertNotIn(":bool", flow)
            self.assertNotIn("returnnull;", flow)
        self.assertIn(
            "returnlookupVerifier(reader,group,identity)catch|err|switch(err){"
            "error.NotFound,error.StoreRootEnrollmentChanged=>returnerror.InvalidCatalogRecord,",
            retained,
        )
        lookup = function_flow(source, "lookupVerifier")
        self.assertIn(
            "identity.pq_key_idorelsereturnerror.StoreRootEnrollmentChanged", lookup
        )
        self.assertIn(
            "enrollment.pqKey(&buf,group,identity.store_id,identity.root_incarnation)",
            lookup,
        )
        self.assertIn("returnenrolledKey(id,raw);", lookup)

        # A cached identity is useful only for the full owner scan. No
        # signature or missing verifier may opt into classical recovery.
        self.assertNotIn("pub const ReleasedRecord", source)
        owner = function_flow(source, "retainedOwnerVerifier")
        self.assertIn(")!*constkeys.PqPublicKey{", owner)
        self.assertIn(
            "if(!confirmed.matchesClaim(claim))returnerror.InvalidCatalogRecord;"
            "returnretainedVerifier(reader,group,confirmed);",
            owner,
        )
        for name, field in (
            ("requireVerifier", "encoded"),
            ("requireBinding", "binding"),
        ):
            flow = function_flow(source, name)
            for value in ("trusted", field):
                self.assertIn(f"{value}orelsereturnerror.InvalidHybridProof;", flow)
        reviewed = {"retainedVerifier", "retainedOwnerVerifier"}
        direct = []
        for path in root.parent.rglob("*.zig"):
            text = path.read_text()
            if any(name in text for name in reviewed):
                direct.extend(
                    (path.relative_to(root.parent).as_posix(), owner, method)
                    for owner, method in operations(text, reviewed, bare=reviewed)
                    if method in reviewed
                )
        self.assertCountEqual(
            direct,
            [
                (
                    "metadata/hybrid_proof.zig",
                    "retainedRootVerifier",
                    "retainedVerifier",
                ),
                (
                    "metadata/hybrid_proof.zig",
                    "retainedOwnerVerifier",
                    "retainedVerifier",
                ),
                (
                    "metadata/relational_index/publication.zig",
                    "verifyOwned",
                    "retainedOwnerVerifier",
                ),
            ],
        )

    def test_historical_proof_readers_share_the_snapshot_enrollment_bound(self):
        root = ROOT / "antfly/src/metadata"
        source = (root / "hybrid_proof.zig").read_text()
        lookup = function_flow(source, "lookupEnrollment")
        self.assertIn("returnclaim.confirmedIdentity(a,raw);", lookup)
        self.assertNotIn("raw.len", lookup)
        identity = (root / "store_root_enrollment.zig").read_text()
        self.assertIn(
            "trydecodeRecord(a,bytes)", function_flow(identity, "confirmedIdentity")
        )
        self.assertIn(
            "bytes.len>max_record_bytes", function_flow(identity, "decodeRecord")
        )

    def test_retained_index_receipts_keep_the_pq_floor_across_root_changes(self):
        source = (
            ROOT / "antfly/src/metadata/relational_index/publication.zig"
        ).read_text()
        flow = function_flow(source, "verifyOwned")
        # Even the first receipt on the first root must carry the envelope.
        stored = source.split("pub const StoredProof = struct", 1)[1]
        decoder = function_flow(stored, "decode")
        self.assertIn(
            "if(!std.mem.startsWith(u8,raw,hybrid_magic))returnerror.InvalidCatalogRecord;",
            decoder,
        )
        self.assertLess(
            decoder.index("hybrid_proof.verify(.index_owner_ack,"),
            decoder.index("decoded.signed.mldsa87=binding;"),
        )
        self.assertIn(
            "if(cached_enrollment==nullor!cached_enrollment.?.matchesClaim(signed.proof.identity)){"
            "cached_enrollment=tryhybrid_proof.retainedEnrollment(a,txn,group,signed.proof.identity);}"
            "constverifier=tryhybrid_proof.retainedOwnerVerifier(txn,group,cached_enrollment.?,signed.proof.identity);"
            "signed.requireVerifier(verifier)catchreturnerror.InvalidCatalogRecord;",
            flow,
        )

    def test_retained_index_deliveries_verify_each_original_signer(self):
        root = ROOT / "antfly/src/metadata/relational_index"
        publication = function_flow(
            (root / "publication.zig").read_text(), "verifyOwned"
        )
        self.assertIn('try@import("delivery_journal.zig").verifyOwner(', publication)
        source = (root / "delivery_journal.zig").read_text()
        check = function_flow(source, "requireEnrollment")
        self.assertIn(
            "constpublic=tryhybrid_proof.retainedRootVerifier(alloc,reader,group,proof.identity);"
            "hybrid_proof.requireVerifier(encoded,public)catchreturnerror.InvalidCatalogRecord;",
            check,
        )
        owner = function_flow(source, "verifyOwner")
        for record, field in (
            ("complete", "consumption_mldsa87"),
            ("record.signed.value", "closure_mldsa87"),
            ("part.target", "claim_mldsa87"),
        ):
            self.assertIn(
                f"tryrequireEnrollment(alloc,reader,group,{record}.proof,incarnation,{record}.{field});",
                owner,
            )
        frozen = function_flow(source, "frozenTargetForRecovery")
        # The dispatch lookup can recycle the buffer containing the historical
        # signature. Its bytes must survive through the subsequent key lookup.
        self.assertLess(
            frozen.index(
                "if(complete.consumption_mldsa87)|encoded|tryalloc.dupe(u8,encoded)elsenull"
            ),
            frozen.index("publication.readDispatch("),
        )
        self.assertIn(
            "tryrequireEnrollment(alloc,reader,group,complete.proof,incarnation,signature);",
            frozen,
        )

    def test_native_index_signers_keep_classical_results_private(self):
        root = ROOT / "antfly/src"
        owner = (root / "api/relational_index/owner_execution.zig").read_text()
        self.assertEqual(owner.count("pub fn signNative("), 2)
        self.assertNotIn("pub fn signClassical(", owner)
        for union in ("Result", "ClaimResult"):
            with self.subTest(union=union):
                source = owner.split(f"pub const {union} = union(", 1)[1]
                fixture = function_flow(source, "signNative")
                self.assertLess(
                    fixture.index(".is_test)@compileError("),
                    fixture.index("returnself.signClassical("),
                )
                signer = function_flow(source, "signNativeHybrid")
                self.assertLess(
                    signer.index("view.ack_pq_key_idorelsereturn"),
                    signer.index("trynext.signClassical("),
                )
                self.assertNotIn("tryself.signClassical(", signer)
        runtime = function_flow(
            (root / "data/runtime.zig").read_text(), "signNativeIndexOwnerResult"
        )
        self.assertIn("result.signNativeHybrid(", runtime)
        self.assertNotIn("result.signNative(", runtime)

    def test_index_delivery_rejects_mixed_signing_policies(self):
        path = ROOT / "antfly/src/metadata/relational_index"
        delivery = (path / "source_delivery.zig").read_text()
        issue = function_flow(delivery, "countersign")
        self.assertLess(
            issue.index("tryself.data.requireTargetPolicy(true)"),
            issue.index("hybrid_proof.signAlloc(.index_source_closure,"),
        )
        stored = (
            (path / "delivery_journal.zig")
            .read_text()
            .split("pub const SourceRecord = struct {", 1)[1]
        )
        head = function_flow(stored, "requireHead")
        self.assertIn(
            "if(signed.closure_mldsa87==null)returnerror.InvalidCatalogRecord;", head
        )
        self.assertIn("data.requireTargetPolicy(true)", head)
        completion = function_flow(stored, "requireCompletionPolicy")
        self.assertIn(
            "consumption_mldsa87orelsereturnerror.InvalidCatalogRecord;", completion
        )
        self.assertIn(
            'encoded.len!=@import("../hybrid_proof.zig").encoded_len', completion
        )
        for method in ("encode", "decode"):
            self.assertIn("tryrequireHead(", function_flow(stored, method))
        for method in ("peek", "completed"):
            self.assertIn("tryrequireCompletionPolicy(", function_flow(stored, method))

    def test_standby_rechecks_original_enrollment_even_for_identical_index_proofs(self):
        source = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        standby = function_flow(source, "verifyStandbyIndexProofTxn")
        self.assertNotIn("return;", standby)
        self.assertIn(
            "if(!std.mem.startsWith(u8,raw,index_publication.StoredProof.hybrid_magic))"
            "returnerror.InvalidMetadataHAEffect;",
            standby,
        )
        self.assertIn("tryindex_publication.proofKey(", standby)
        self.assertIn(
            "requiredOwnerVerifierTxn(txn,group,retained.signed.proof.identity,.index_publication)",
            standby,
        )
        self.assertIn("tryretained.signed.requireVerifier(public)", standby)
        delivery = function_flow(source, "verifyStandbyIndexDeliveryTxn")
        self.assertNotIn("return;", delivery)
        self.assertIn(
            "if(retained.completion!=null)returnerror.InvalidMetadataHAEffect;",
            delivery,
        )
        for witness in ("record.signed.value", "part.target", "completion"):
            self.assertIn(
                f"tryself.requireIndexDeliveryVerifierTxn(txn,group,{witness});",
                delivery,
            )
        for body in (
            standby,
            delivery,
            function_flow(source, "requireIndexDeliveryVerifierTxn"),
        ):
            self.assertNotIn("requireIndexOwnerRootProofTxn(", body)

    def test_initial_fk_journal_pins_the_submitted_hybrid_binding(self):
        root = ROOT / "antfly/src/data"
        source = (root / "native_initial_fk_retirement.zig").read_text()
        issue = function_flow(source, "sign")
        self.assertIn("trybinding.signHybrid(root,pq)", issue)
        save = function_flow(source, "persistProvision")
        self.assertLess(save.index("BindingProof.sign("), save.index("writeImmutable("))
        self.assertIn("marker.group_id),proof)", save)
        load = function_flow(source, "readProvision")
        self.assertIn("parseFromSlice(BindingProof,", load)
        self.assertIn("proof.binding.verifyPq(&trypq.verifier(),&signature)", load)
        self.assertLess(load.index("verifyPq("), load.index("returnparsed.value"))

        runtime = (root / "runtime.zig").read_text()
        signer = function_flow(runtime, "initialChildSigner")
        for identity in ("fk_generation_pq_key_id", "sql_binding_pq_key_id"):
            self.assertLess(signer.index(identity), signer.index("loadPinnedPqSigner("))
        control = function_flow(runtime, "nativeFkInitialChildControl")
        self.assertLess(
            control.index("initialChildSigner("),
            control.index("provisionNativeInitialChildAtRoot("),
        )
        self.assertIn("provision_journal.resultorelsereturnerror.", control)
        submit = function_flow(runtime, "signedInitialChildBootstrap")
        self.assertNotIn(".signHybrid(", submit)
        self.assertIn("proof.binding", submit)
        self.assertIn("sql_binding_mldsa87=proof.signature", submit)

    def test_initial_fk_cleanup_requires_authenticated_discovery(self):
        root = ROOT / "antfly/src/data"
        source = (root / "fk_retirement_worker.zig").read_text()
        fetch = function_flow(source, "fetch")
        self.assertEqual(fetch.count("tryread("), 1)
        issue = fetch.index("wire.SignedPageRequest.sign(")
        self.assertLess(fetch.index("signing.loadPqIdentity("), issue)
        self.assertLess(issue, fetch.index("tryread("))
        wire = (root.parent / "metadata/fk_initial_retirement_wire.zig").read_text()
        sign = function_flow(wire, "sign")
        self.assertLess(sign.index("root.sign("), sign.index("Family.fk_page.sign("))
        self.assertLess(sign.index("Family.fk_page.sign("), sign.index("returnresult"))
        self.assertNotIn("pub fn countersign(", wire)
        self.assertIn("page.value.ack_pq_key_idorelsereturnerror.", fetch)
        process = function_flow(source, "process")
        self.assertLess(
            process.index("self.ack_signer.root_incarnation"),
            process.index("self.callbacks.acquire("),
        )
        self.assertIn("SignedReceipt.signHybrid(", process)
        self.assertNotIn("SignedReceipt.sign(", process)
        runtime = function_flow(
            (root / "runtime.zig").read_text(), "runInitialFkRetirementRound"
        )
        auth = runtime.index("initial_fk_page_auth.fetch(")
        for action in ("worker.process(", "worker.recover(", "worker.collectTrash("):
            self.assertLess(auth, runtime.index(action))

    def test_owner_receipts_only_expose_complete_hybrid_signatures(self):
        root = ROOT / "antfly/src"
        owner = (root / "metadata/owner_root_attestation.zig").read_text()
        legacy = function_flow(owner, "sign")
        self.assertLess(
            legacy.index(".is_test)@compileError("), legacy.index("self.signRoot(")
        )
        self.assertNotIn("pub fn signRoot(", owner)
        self.assertNotIn("pub fn countersign(", owner)
        issue = function_flow(owner, "signHybrid")
        self.assertLess(
            issue.index("pq.root_incarnation!="), issue.index("tryself.signRoot(")
        )
        self.assertLess(
            issue.index("tryself.signRoot("),
            issue.index("result.mldsa87=tryfamily.sign("),
        )
        self.assertLess(
            issue.index("result.mldsa87=tryfamily.sign("), issue.index("returnresult;")
        )
        runtime = function_flow(
            (root / "data/runtime.zig").read_text(), "fkInitialChildControl"
        )
        self.assertLess(
            runtime.index("signing.loadPqIdentity("),
            runtime.index("receipt.root_attestation=try"),
        )
        self.assertIn(".signHybrid(root,&pq,logical_digest)", runtime)
        rotation = (root / "metadata/managed_table_file.zig").read_text()
        self.assertIn(
            ".hybrid=tryunsigned.signHybrid(root,pq,logical)",
            function_flow(rotation, "signHybrid"),
        )

    def test_checkpoint_recovery_observes_a_pinned_archive_without_republishing(self):
        root = ROOT / "antfly/src/metadata"
        # Only explicit retry may resume an uncertain command. The CLI's
        # verification action must begin from a terminal, pinned journal.
        cli = (root.parent / "cmd/managed_checkpoint.zig").read_text()
        self.assertIn(
            "if(before.pending_command!=null)returnerror.MetadataMutationOutcomeUnknown;"
            "if(action==.verify){if(before.phase!=.verify)returnerror.IncompleteCheckpointActivation;"
            "returnbinding.recoverPublication(source,a,context,store.journal());}",
            function_flow(cli, "advance"),
        )
        plan = (root / "managed_checkpoint_plan.zig").read_text()
        self.assertIn(
            ".observed_archive=self.published", function_flow(plan, "publication")
        )
        self.assertIn(
            "constinput=session.state.publication();",
            function_flow(plan, "recoverPublication"),
        )
        store = (root / "storage/apply_store.zig").read_text()
        enrolled = function_flow(store, "checkpointEnrollmentTxn")
        self.assertIn(
            "constfloor=(trycheckpoint_policy.readCohortActivation(scope,trystagingGet(txn,floor_key),"
            "retained.digest))orelsereturnerror.IncompleteCheckpointActivation;",
            enrolled,
        )
        prepared = function_flow(store, "prepareCheckpointChangeTxn")
        self.assertLess(
            prepared.index(
                "constenrolled=tryself.checkpointEnrollmentTxn(a,txn,group,data);"
            ),
            prepared.index("constfloor=enrolled.floor;"),
        )
        self.assertIn(
            "checkpoint_change.publishedProgress(a,txn,.{.metadata_group=group,.published=floor,",
            prepared,
        )
        change = (root / "managed_checkpoint_change.zig").read_text()
        terminal = function_flow(change, "publishedProgress")
        self.assertIn(
            "if(command.publish.observed_archive)|expected|tryexpected.require(terminal.published,verified.checksum);",
            terminal,
        )
        self.assertIn(".observed=true,", terminal)
        self.assertIn(".published=terminal.published,", terminal)
        self.assertIn(
            "if(command.*==.publishandcommand.publish.observed_archive!=null)returnerror.CheckpointActivationChanged;",
            function_flow(change, "prepare"),
        )
        submit = function_flow((root / "catalog_store_root.zig").read_text(), "submit")
        self.assertLess(
            submit.index("if(progress.value.observed)returnverified;"),
            submit.index("Session.commitConditional("),
        )

    def test_managed_checkpoint_issuance_requires_both_pins_and_activation(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        peer = function_flow(runtime, "resolveManagedCohortPeer")
        # One linearizable catalog transaction validates the exact file,
        # cohort, current policy and both pinned verifiers. It cannot be
        # replaced by an ordinary policy read or two unrelated snapshots.
        self.assertEqual(peer.count("callManagedFileCatalog("), 1)
        self.assertIn(".managed_checkpoint_authority=", peer)
        self.assertIn(".include_transfer_binding=true", peer)
        current = peer.index(
            "trypolicy.value.requireCurrent(a,mounted.plan,mounted.reporter,peer)"
        )
        policy = (root / "metadata/managed_checkpoint_policy.zig").read_text()
        authority = function_flow(policy, "requireCurrent")
        self.assertIn("!std.meta.eql(self.plan,plan)", authority)
        self.assertIn("self.reporter!=reporter", authority)
        self.assertIn("self.peer.node_id!=peer", authority)
        self.assertIn("tryself.policy.requirePlan(a,plan);", authority)
        bound = function_flow(policy, "requirePlan")
        self.assertIn(
            "plan.cohort_digestorelsereturnerror.StoreRootEnrollmentChanged", bound
        )
        self.assertIn(
            "!std.crypto.timing_safe.eql([32]u8,self.cohort,commitment)", bound
        )
        self.assertIn(".ReservationOffer.digest(a,plan)", bound)
        self.assertIn(
            "!std.crypto.timing_safe.eql([32]u8,self.file_plan_digest,digest)", bound
        )
        voters = peer.index("mount.link.checkpointVoters(")
        self.assertLess(current, voters)
        self.assertIn("mount.owner_epoch!=mounted.epoch", peer[current:voters])
        self.assertIn("!std.meta.eql(mount.plan,mounted.plan)", peer[current:voters])
        self.assertLess(voters, peer.index("ManagedPeer.cohortMembership("))
        transaction = function_flow(
            (root / "metadata/storage/apply_store.zig").read_text(),
            "managedCheckpointAuthorityJson",
        )
        reply = transaction.index("checkpoint_policy.TransferAuthority{")
        self.assertIn("ticket.verifiedCohort(", transaction[:reply])
        self.assertIn("resolveStoreRootPqPinsTxn(", transaction[:reply])
        self.assertIn("checkpoint_policy.readCohortActivation(", transaction[:reply])
        self.assertIn(
            ".file_plan_digest=trymanaged_file.ReservationOffer.digest(a,ticket.file.entry.plan),",
            transaction[:reply],
        )
        self.assertIn(".file_plan_digest=policy.file_plan_digest,", transaction[:reply])
        self.assertIn(".plan=ticket.file.entry.plan", transaction[reply:])
        # The ordinary offer and both sides of activation use a compact
        # response. Each must bind it to the file of its own mounted voter.
        read = function_flow(runtime, "readCheckpointAuthority")
        self.assertLess(
            read.index("tryparsed.value.requirePlan(a,plan);"),
            read.index("returnparsed.value;"),
        )
        for name in ("resolveCheckpointAuthority", "approveCheckpointActivation"):
            self.assertIn(
                "tryreadCheckpointAuthority(server,self.alloc,self.plan,",
                function_flow(runtime, name),
            )
        self.assertIn(
            "ManagedCohortMount.readCheckpointAuthority(self,self.alloc,mount.plan,",
            function_flow(runtime, "runManagedCheckpointProofRollout"),
        )
        self.assertIn(
            "verified.policy_revisionorelsereturnerror.CheckpointProofDowngrade", peer
        )
        self.assertIn("CheckpointCredentials.fromPins(", peer)
        link = (root / "raft/transport/managed_cohort.zig").read_text()
        transcript = function_flow(link, "policyTranscript")
        self.assertIn(
            "purpose==.checkpoint_offerandresolved.policy_revision==null", transcript
        )
        for name in ("signCheckpointOffer", "verifyCheckpointOffer"):
            flow = function_flow(link, name)
            self.assertIn(
                "checkpoint_authorityorelsereturnerror.InvalidCheckpointVerifier", flow
            )
            self.assertIn("policyTranscript(.checkpoint_offer,", flow)
        access = function_flow(
            (root / "raft/transport/managed_snapshot_peer.zig").read_text(),
            "resolveAccess",
        )
        self.assertIn("scope.policy_revision==0", access)
        self.assertIn("scope.ordinary_route=tryaccess.identity(transfer,role)", access)
        ordinary = function_flow(runtime, "resolveManagedPeer")
        self.assertIn(".store_root_pq_pins=peers", ordinary)
        self.assertEqual(ordinary.count("CheckpointCredentials.fromPins("), 2)
        snapshot = (root / "raft/transport/managed_snapshot_peer.zig").read_text()
        self.assertIn("checkpoint: CheckpointCredentials,", snapshot)
        offer = snapshot.split("const Offer = struct", 1)[1].split("};", 1)[0]
        self.assertRegex(offer, r"\bpq_offer:\s*\[\]const u8\s*(?:,|$)")
        response = function_flow(snapshot, "respond")
        for verifier in ("verifyRequest", "verifyProbe"):
            self.assertLess(
                response.index(f"context.{verifier}("),
                response.index("record.open("),
            )
        negotiation = function_flow(snapshot, "negotiateProof")
        # Authenticate the peer before issuing a publication or upload proof.
        for verifier in ("verifyGrant", "verifyReceipt"):
            self.assertLess(
                negotiation.index(f"context.{verifier}("),
                negotiation.index("context.publication("),
            )
        self.assertLess(
            negotiation.index("context.verifyProbe("),
            negotiation.index("context.upload("),
        )
        verify = function_flow(snapshot, "verifyGrantAndCheckpoint")
        for name in ("verifyUpload", "verifyReceipt", "verifyPublication"):
            self.assertIn(f"context.{name}(", verify)

    def test_directory_compaction_checks_enrolled_peers_before_granting_transfer(self):
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        guard = function_flow(runtime, "requireDirectorySnapshotPins")
        self.assertIn("tryself.directorySnapshotPins(", guard)
        self.assertIn("deadline,cancellation,null)", guard)
        readiness = function_flow(runtime, "directorySnapshotPins")
        self.assertIn("stageorelse.replay", readiness)
        self.assertIn("ManagedPeer.directoryRoster(", readiness)
        peer = (
            ROOT / "antfly/src/raft/transport/managed_snapshot_peer.zig"
        ).read_text()
        self.assertIn("directoryRoster(", function_flow(peer, "directoryVoters"))
        placements = readiness.index("for(catalog.placement_intents)")
        pins = readiness.index(".store_root_pq_pins=.{donor,recipient}")
        self.assertIn("intent.store_id!=donor.store_id", readiness[placements:pins])
        self.assertIn("recipient.store_id!=intent.store_id", readiness[placements:pins])
        self.assertIn("peer==change.outgoing", readiness[placements:pins])
        self.assertIn("!donor_pinned", readiness[pins:])
        self.assertIn("!incoming_pinned", readiness[pins:])
        self.assertIn(
            "replacement.?.recheckDonor(", function_flow(runtime, "resolveManagedPeer")
        )
        self.assertIn("CheckpointCredentials.enrolledPins(", readiness)
        self.assertIn("snapshotVoterIdentity(", readiness)
        self.assertIn(
            "snapshotVoterIdentity(", function_flow(runtime, "resolveManagedPeer")
        )
        admission = function_flow(runtime, "admitDirectoryCompaction")
        check = admission.index("self.requireDirectorySnapshotPins(")
        grant = admission.index("group.admitSnapshotTransfer(")
        self.assertLess(check, grant)
        # The metadata read leaves the Raft mutex free. Recheck incarnation
        # after the read and retain the exact term and voter configuration.
        self.assertIn("group_incarnations.get(group_id)", admission[check:grant])
        self.assertIn("group.admitSnapshotTransfer(term,conf)", admission)

    def test_backup_reader_evidence_only_admits_existing_installs(self):
        data = ROOT / "antfly/src/data"
        runtime = (data / "runtime.zig").read_text()
        preflight = function_flow(runtime, "preflightBackupControl")
        for check in (
            "!plan.supportsStatementPeer(caps)",
            "affirmative<scope.voters/2",
            "store.installedStatementRoute(",
            "store.committedNormalEntry(",
        ):
            self.assertLess(
                preflight.index(check), preflight.index("BackupControl.verify(")
            )
        attempt = function_flow(runtime, "proposeRaftBatchGroupAttempt")
        self.assertIn(
            "if(control.fence.role==.backup_snapshot)tryself.preflightBackupControl(",
            attempt,
        )
        self.assertIn(
            "req.relational_topology.?.fence.role!=.backup_snapshotor"
            "!pin.current(raft.host.http_host.host)",
            attempt,
        )
        self.assertLess(
            attempt.index("switch(proof){.unanimous"),
            attempt.index("proposeWithReceipt(group_id,barrier,"),
        )
        install = function_flow(runtime, "preflightStatementInstall")
        self.assertNotIn("BackupControl", install)
        self.assertIn("self.dataRaftBatchProtocolPreflight(", install)
        source = (data / "context_reader_admission.zig").read_text()
        control = source.split("pub const BackupControl = struct", 1)[1]
        verify = function_flow(control, "verify")
        for check in (
            "!protocol.isMountedStatementFloor(",
            "installed.replacement!=null",
            "installed.intent.usesQuePaxa()",
            "!std.mem.eql(u8,expected,actual)",
        ):
            self.assertIn(check, verify)
        current = function_flow(control, "matches")
        for check in (
            "!self.install.matches(history)",
            "protocol.changesStatementRoute(",
            "entry.index<self.install.index",
            "self.barrier_digest",
        ):
            self.assertIn(check, current)

    def test_learner_compaction_keeps_the_suffix_until_promotion(self):
        sources = ROOT.parent / "lib/raft/src/runtime"
        group = (sources / "group.zig").read_text()
        limit = function_flow(group, "learnerCompactionLimit")
        self.assertIn("!self.snapshotTransferAdmitted()", limit)
        self.assertIn("@max(floor,peer.match_index)", limit)
        self.assertIn("@min(acknowledged,retained)", limit)
        grant = function_flow(group, "grantSnapshotTransfer")
        self.assertIn("cut<self.pending_compact_index", grant)
        self.assertIn("error.SnapshotRetentionConflict", grant)
        self.assertIn("!conf.eql(current.conf_state)", grant)
        ready = function_flow(group, "learnerReadyForPromotion")
        for condition in (
            "state.applied_index!=through",
            "state.conf_state.learners[0]!=node",
            "peer.recent_active",
            "peer.pending_snapshot_attempt==null",
            "peer.match_index>=through",
        ):
            self.assertIn(condition, ready)
        host = (sources / "multi_raft.zig").read_text()
        dispatch = function_flow(host, "dispatchNextSnapshotCompaction")
        self.assertIn("grp.learnerCompactionLimit(),selected.learner_refresh", dispatch)
        publish = function_flow(host, "publishCompletedSnapshotCompaction")
        # The worker may discard an unsubmitted image. After submission,
        # storage borrows the same image until completion or teardown.
        submitted = publish.split(".success=>|*completed|{", 1)[1]
        self.assertLess(
            submitted.index("if(pending.kind==.snapshot)return"),
            submitted.index("self.clearSnapshotPublish("),
        )
        self.assertLess(
            publish.index("grp.learnerCompactionLimit()"),
            publish.index("completed.compact_index>limit"),
        )
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        prepare = function_flow(runtime, "prepareStatementAddition")
        self.assertLess(
            prepare.index(
                "live.learnerReadyForPromotion(incoming,observed.applied_index)"
            ),
            prepare.index("self.probeStatementReplacement("),
        )
        addition = runtime.split("const StatementAddition = struct", 1)[1]
        self.assertIn(
            "self.permit.promotionand!group.learnerReadyForPromotion("
            "self.permit.incoming,self.permit.applied)",
            function_flow(addition, "current"),
        )
        ladder = (ROOT.parents[1] / "scripts/ci/zig-statement-ladder.sh").read_text()
        self.assertIn(
            "multi raft pending snapshot keeps its payload through a leader change",
            ladder,
        )
        self.assertIn(
            "admitted learner keeps its acknowledged suffix through checkpoint refresh and promotion",
            ladder,
        )

    def test_statement_replacement_rechecks_directory_authority_around_decoders(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        check = function_flow(runtime, "prepareStatementAddition")
        probe = check.index("self.probeStatementReplacement(")
        first = check.index("self.directorySnapshotPins(")
        last = check.rindex("self.directorySnapshotPins(")
        self.assertLess(
            check.index("!protocol.supportsRaftPortableSnapshotFloor("), first
        )
        self.assertLess(first, probe)
        self.assertLess(probe, last)
        self.assertIn("!protocol.isMountedStatementFloor(", check[:first])
        self.assertIn("trysource.requireInstalled(", check[probe:last])
        self.assertIn("!after.confirms(retained)", check[last:])
        decoder = function_flow(runtime, "supportsStatementPeer")
        for binding in (
            "caps.data_raft_batch_protocol_version==self.statement_carrier",
            "protocol.supportsStatementDecoder(caps.statement_v1)",
            "caps.artifact_effect_protocol>=protocol.statement_audience_protocol",
        ):
            self.assertIn(binding, decoder)
        ordinary = function_flow(
            runtime, "dataRaftBatchProtocolPreflightWithRegistration"
        )
        self.assertIn("!plan.supportsStatementPeer(capabilities)", ordinary)
        replacement = function_flow(runtime, "probeStatementReplacement")
        for binding in (
            "plan.conf_state_fingerprint!=dataRaftConfStateFingerprint(conf)",
            "!handoff.change.matches(conf.voters,conf.learners)",
            "self.readDataRaftCapabilities(",
            "if(peer.node_id==handoff.change.outgoing).onceelse.retry_timeout",
            "err!=error.ConnectionRefusedorpeer.node_id!=handoff.change.outgoing",
            "handoff.drainingorelsereturnerror.ReadUnavailable",
            "!plan.supportsStatementPeer(caps)",
            "!self.dataRaftProtocolProbeActive(deadline,cancellation)",
        ):
            self.assertIn(binding, replacement)
        self.assertNotIn("self.probeDataRaftCapabilities(", replacement)
        admission = function_flow(runtime, "requireStatementInstall")
        self.assertIn("self.admitsStatementInstall(current_fingerprint)", admission)
        self.assertIn("self.failure==.unavailable", admission)
        self.assertIn("returnerror.ReadUnavailable", admission)
        self.assertIn("returnerror.UnsupportedRaftBatchProtocolVersion", admission)
        self.assertIn("!before.current(&after)", check[last:])
        membership = function_flow(runtime, "admitMembership")
        self.assertLess(
            membership.index("!item.current(server)"),
            membership.index("admission.checkMembership("),
        )
        policy = (root / "data/merge_membership_admission.zig").read_text()
        self.assertIn("self.incoming_members,addition)", membership)
        check = function_flow(policy, "checkMembership")
        self.assertIn(
            "if(incoming.len!=0orlower!=context.retained_entries.lenor"
            "!allowed.admits(observed,context))returnerror.MembershipChangeFenced;",
            check,
        )
        self.assertIn(
            "for(incoming)|proof|{if(proof.matches(observed,context,entry.data))break;"
            "}elsereturnerror.MembershipChangeFenced;",
            check,
        )
        incoming = function_flow(policy, "matches")
        for binding in (
            "context.origin==.localandcontext.proposed_entries.len==1",
            "context.request_id==null",
            "self.group==context.group_id",
            "self.previous.eql(context.conf_state)",
            "std.mem.eql(u8,&self.target,&(observed.statement_targetorelsereturnfalse))",
            "std.mem.eql(u8,self.change,proposal)",
        ):
            self.assertIn(binding, incoming)
        exact = function_flow(policy, "admits")
        self.assertIn("context.origin!=.local", exact)
        self.assertIn("!self.conf.eql(conf)", exact)
        self.assertIn(
            "canonicalEntry(context.proposed_entries[0],self.incoming,self.promotion)",
            exact,
        )
        canonical = function_flow(policy, "canonicalEntry")
        for binding in (
            "entry.entry_type!=.conf_change_v2",
            ".node_id=incoming",
            ".add_nodeelse.add_learner_node",
            "raft.ConfChangeV2{.changes=&changes}",
            "std.mem.eql(u8,expected,entry.data)",
        ):
            self.assertIn(binding, canonical)
        peer = (root / "raft/transport/managed_snapshot_peer.zig").read_text()
        self.assertIn(
            "directoryReplacementAt(intents,group,.replay)",
            function_flow(peer, "directoryReplacement"),
        )

    def test_drain_receipt_is_bound_to_the_mounted_learner_and_stable_suffix(self):
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        receipt = runtime.split("const DrainingVoter = struct", 1)[1]
        capture = function_flow(receipt, "capture")
        for binding in (
            "store.store_id!=change.outgoing_store",
            "!store.drain_requested",
            "store.reporter_incarnation==0",
            "store.replica_root_incarnation==0",
            "!std.meta.eql(report.voter_set_fingerprint,expected)",
            "report.raft_membership_index!=report.raft_applied_index",
        ):
            self.assertIn(binding, capture)
        installed = function_flow(receipt, "requireInstalled")
        self.assertIn("!self.covers(observed,route.installed)", installed)
        cover = function_flow(receipt, "covers")
        self.assertIn("installed.index<=self.applied", cover)
        self.assertIn("installed.term<=self.term", cover)
        self.assertIn("head.seal==null", cover)
        self.assertIn("Stamp.Route.capture(&route.fence)", installed)
        self.assertIn("!protocol.isMountedStatementFloor(", installed)
        self.assertIn("route.target().admissionDigest(a)", installed)
        stable = function_flow(receipt, "current")
        self.assertIn("status.hard.commit_index!=applied", stable)
        self.assertIn("core.log.stable_index<applied", stable)
        suffix = function_flow(receipt, "matches")
        active = function_flow(receipt.split("const Budget = struct", 1)[1], "active")
        self.assertIn("background_jobs_shutdown.load(.acquire)", active)
        self.assertIn(
            "dataRaftProtocolProbeActive(self.deadline,self.cancellation)", active
        )
        self.assertLess(
            suffix.index("!budget.active()"),
            suffix.index("continuesAppliedRoute(entry.data,route)"),
        )
        self.assertIn("returnadded==(learner!=null)andbudget.active()", suffix)
        self.assertIn("self.receipt.applied<base", suffix)
        self.assertIn("head.term!=self.head_term", suffix)
        self.assertIn("self.head_index==baseandself.head_term!=base_term", suffix)
        self.assertIn("entry.entry_type==.normalandentry.data.len==0", suffix)
        self.assertIn("entry.index<=self.head_index", suffix)
        self.assertIn("continuesAppliedRoute(entry.data,route)", suffix)
        entries = (ROOT / "antfly/src/data/statement_entry.zig").read_text()
        continuation = function_flow(entries, "continuesAppliedRoute")
        self.assertIn("Stamp.decodeBound(&stamp,route)", continuation)
        self.assertIn(".seal,.topology,.owner_control,.merge_copy=>false", continuation)
        self.assertIn("Addition.canonicalEntry(", suffix)
        addition = runtime.split("const StatementAddition = struct", 1)[1]
        self.assertIn("!source.current(", function_flow(addition, "current"))
        checkpoint = function_flow(runtime, "mountedLearnerCheckpoint")
        probe = checkpoint.index("self.probeStatementReplacement(")
        self.assertLess(checkpoint.index("self.directorySnapshotPins("), probe)
        self.assertLess(probe, checkpoint.rindex("self.directorySnapshotPins("))
        self.assertIn("trysource.requireInstalled(", checkpoint)
        self.assertIn("!after.confirms(retained)", checkpoint)
        compact = function_flow(runtime, "admitDirectoryCompaction")
        self.assertIn(
            "conf.learners.len==1andprotocol.isMountedStatementFloor(marker)", compact
        )
        self.assertIn("self.dataRaftBatchProtocolPreflight(", compact)
        self.assertLess(
            compact.index("!source.current(group,applied,conf.learners[0],budget)"),
            compact.index(
                "group.admitLearnerSnapshotTransfer(term,conf,source.receipt.applied)"
            ),
        )
        self.assertLess(
            compact.index("!source.current(group,applied,conf.learners[0],budget)"),
            compact.index("group.admitSnapshotTransfer("),
        )

    def test_selinux_approval_families_share_mandatory_ml_dsa(self):
        domain = ROOT / "antfly-embedded/src/system_catalog"
        approvals = (domain / "security_labels.zig").read_text()
        for cut in ("KernelCreate", "KernelRelabel"):
            self.assertIn(f"pub const Approval = ApprovalFor({cut});", approvals)
        shared = function_flow(approvals, "ApprovalFor")
        self.assertIn("signature:codec.PqSignature", shared)
        self.assertIn("codec.sign(key,&digest,approval_context)", shared)
        self.assertIn(
            "codec.verify(&verifier,&digest,approval_context,&self.signature)", shared
        )
        self.assertIn("verifier:Verifier", shared)
        for path in (
            domain / "security_labels.zig",
            domain / "selinux_linux.zig",
            ROOT / "antfly/src/pgwire/selinux_bootstrap.zig",
        ):
            self.assertNotIn("Ed25519", path.read_text(), path)

    def test_native_and_managed_raft_channels_require_enrolled_voters(self):
        root = ROOT / "antfly/src"
        metadata = (root / "metadata/storage/apply_store.zig").read_text()
        for name in ("nativePrimaryCutJson", "nativeCanceledRestoreMountCutJson"):
            flow = function_flow(metadata, name)
            self.assertIn(".writerPins(a,&txn)", flow)
            self.assertLess(
                flow.index(".writerPins("),
                flow.index("record_json.valueAlloc(alloc,cut,"),
            )
        link = (root / "raft/transport/managed_cohort.zig").read_text()
        native = function_flow(link, "initNative")
        self.assertIn("cut.writer_pins.len!=plan.members.len", native)
        self.assertIn("for(cut.writer_pins)|pin|hash.update(&pin)", native)
        for name in ("acceptOpen", "establish", "acceptEnvelope"):
            self.assertIn("verifyPeerProof(", function_flow(link, name))
        rows = (root / "data/managed_row_log.zig").read_text()
        self.assertIn("root.verifier()", function_flow(rows, "init"))
        self.assertIn(
            "tryfamily(purpose).verifyPinned(pin,public,&message(transcript,classical,pin),proof[public_size..]);",
            function_flow(rows, "verifyContribution"),
        )
        self.assertIn(
            "verifyContribution(contribution,pin,.approval,&transcript,signature)catchreturnerror.InvalidManagedApplyIdentity;",
            function_flow(rows, "verifyPinned"),
        )
        for name in ("acceptRowActivation", "collectRowActivation"):
            flow = function_flow(link, name)
            self.assertIn("verifyContribution(", flow)
            self.assertIn(".countersign(", flow)

    def test_publication_cleanup_pins_enrolled_signer_before_raft_write(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        collection = function_flow(runtime, "signedPublicationCollection")
        pin = collection.index("ownerReceiptSigner(")
        write = collection.index("submitPublicationControl(")
        submit = function_flow(runtime, "submitPublicationControl")
        self.assertIn("proposeRaftBatchGroupWithLeaderWait(", submit)
        self.assertIn("mounted.batchOwned(", submit)
        self.assertIn(
            "requireSamePublicationWork(initial,signer.work)", collection[write:]
        )
        self.assertLess(pin, write)
        self.assertIn(
            ".permission=permission,.identity=identity", collection[pin:write]
        )
        self.assertIn("deferstd.crypto.secureZero(u8,&pq.seed)", collection[pin:write])
        self.assertLess(
            collection.index("std.meta.eql(identity,signer.proof.identity)", write),
            collection.index("receipt.countersign(a,&pq)"),
        )
        signer = function_flow(runtime, "ownerReceiptSigner")
        self.assertIn(
            "parsed.valueorelsereturnerror.StoreRootEnrollmentChanged", signer
        )
        store = (root / "metadata/storage/apply_store.zig").read_text()
        for name in (
            "publicationCollectionVerifierTxn",
            "requireRootCountersignatureTxn",
        ):
            self.assertIn("requiredOwnerVerifierTxn(", function_flow(store, name))
        ack = function_flow(store, "applyPublicationCollectionAckTxn")
        self.assertLess(
            ack.index("ack.verifyCountersignature("), ack.index("journal.accept")
        )

    def test_proof_negotiation_limits_classical_replay_to_reviewed_paths(self):
        root = ROOT / "antfly/src"
        store = "metadata/storage/apply_store.zig"
        common = (root / "metadata/hybrid_proof.zig").read_text()
        decision = function_flow(common, "negotiate")
        self.assertIn(")!Live{", decision)
        self.assertIn(
            "if(!self.active(activated)or!reporter_ready)"
            "returnerror.TableTopologyProtocolUpgradeRequired;",
            decision,
        )
        self.assertNotIn("classical", decision)
        live = common.split("pub const Live = struct", 1)[1].split(
            "pub const ReleasedProof", 1
        )[0]
        self.assertIn(
            ")!*constkeys.PqPublicKey", function_flow(live, "requiredVerifier")
        )
        self.assertNotIn("!?*const", live)
        self.assertNotIn("verifierForReplay", live)
        managed = "ProofPolicy.managed_file.negotiate(activation.version,true)"
        calls = {
            "checkManagedTableFileTxn": managed,
            "managedReadVerifierTxn": managed,
            "managedCohortFileWorkJson": managed,
            "sqlBindingPolicyTxn": (
                "ProofPolicy.sql_binding.negotiate(activation.version,"
                "capability>=metadata_table_manager.native_sql_binding_pq_version)"
            ),
        }
        replay = {
            "acknowledgedFkVerifierTxn": "acknowledged_fk_retirement",
        }
        reviewed = {"negotiate", "verifierForReplay"}
        observed = []
        for layer in ("metadata", "system_catalog", "storage/hot_standby"):
            for path in (root / layer).rglob("*.zig"):
                source = path.read_text()
                if not any(method in source for method in reviewed):
                    continue
                observed.extend(
                    (path.relative_to(root).as_posix(), owner, method)
                    for owner, method in operations(source, reviewed)
                    if method in reviewed
                )
        self.assertCountEqual(
            observed,
            [(store, name, "negotiate") for name in calls]
            + [(store, name, "verifierForReplay") for name in replay],
        )
        source = (root / store).read_text()
        for name, call in calls.items():
            with self.subTest(name=name):
                self.assertIn("try" + call + ";", function_flow(source, name))
        for name, family in replay.items():
            with self.subTest(name=name):
                self.assertIn(
                    f"returnReleasedProof.{family}.verifierForReplay("
                    "activation.version,tryenrolledKeyRowTxn(txn,group,enrolled));",
                    function_flow(source, name),
                )
        self.assertNotIn("replayedIndexVerifierTxn", source)
        for name in (
            "requireIndexDeliveryVerifierTxn",
            "verifyStandbyIndexProofTxn",
            "prepareRelationalIndexOwnerAckTxn",
            "nativeIndexAckSigningViewTxn",
            "raftIndexSigningViewModeTxn",
        ):
            with self.subTest(name=name):
                flow = function_flow(source, name)
                self.assertIn("self.requiredOwnerVerifierTxn(", flow)
                self.assertIn(",.index_publication)", flow)
                self.assertNotIn("verifierForReplay", flow)

    def test_optional_root_verifier_cannot_admit_fresh_classical_receipts(self):
        store = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        native = ("requireHiddenFkReceiptTxn", "requireNativeFkReceiptTxn")
        ack = "ackInitialFkRetirementTxn"
        # Review every additional caller of the nullable verifier. Live
        # admission normally uses requiredOwnerVerifierTxn directly.
        method = "acknowledgedFkVerifierTxn"
        self.assertCountEqual(
            [owner for owner, name in operations(store, {method}) if name == method],
            [ack],
        )
        for name in native:
            flow = function_flow(store, name)
            self.assertLess(
                flow.index("constverifier=tryself.requiredOwnerVerifierTxn("),
                flow.index("trycontract.verifyNativePq(receipt,verifier)"),
            )
        self.assertIn(
            "constack_verifier=if(group_work.ackedandstore_work.ackedandsigned.mldsa87==null)"
            "tryself.acknowledgedFkVerifierTxn(txn,metadata_group_id,identity)"
            "elsetryself.requiredOwnerVerifierTxn(txn,metadata_group_id,identity,.initial_fk_retirement)",
            function_flow(store, ack),
        )

    def test_released_child_proof_is_bound_to_the_original_raft_cut(self):
        store = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        cut = "releasedRaftCutTxn"
        check = "requireInitialChildRootReceiptTxn"
        self.assertCountEqual(
            [
                (owner, method)
                for owner, method in operations(store, {cut, check})
                if method in {cut, check}
            ],
            [
                (check, cut),
                ("releasedReservationReplayTxn", cut),
                ("applyFkInitialCreateTxn", check),
            ],
        )
        provenance = function_flow(store, cut)
        for gate in (
            "self.active_resolver_apply_position",
            "position.index==0orposition.term==0",
            "checkpointTxn(txn,group)",
            "cp.input_kind!=.committed_entriesorcp.quepaxa_prefix!=nullorcp.commit_index<position.index",
            "requireTopologyActivationWithAllocatorTxn(",
            "activation.version!=topology_protocol.bound_session_versionoractivation.statement_decoder_v1",
            "returnidentity.statement_format==.none;",
        ):
            self.assertIn(gate, provenance)
        self.assertIn(
            "if(!tryself.releasedRaftCutTxn(a,txn,group))returnfalse;",
            function_flow(store, "releasedReservationReplayTxn"),
        )
        publication = function_flow(store, "applyFkInitialCreateTxn")
        self.assertIn(
            "elseif(native_publication){tryself.requireHiddenFkReceiptTxn(a,txn,group_id,previous,receipt);"
            "}elseif(previous.plan.retirement_scope==.hosted_storeandreceipt.action.attestsChildRoot()){"
            "tryself.requireInitialChildRootReceiptTxn(txn,group_id,receipt,if(committed).orderedelse.submission);",
            publication,
        )
        flow = function_flow(store, check)
        before, after = flow.split("proof.verify(receipt.digest())")
        for gate in (
            "if(proof.mldsa87!=null){",
            "self.groupProofVerifierTxn(txn,group_id,.initial_child,enrolled,true",
            "proof.verifyPq(verifier,receipt.digest())catchreturnerror.InitialChildRootReceiptChanged;}else{",
            "delivery!=.ordered",
            "!receipt.action.attestsChildRoot()",
            "receipt.native_attestation!=null",
            "proof.identity.pq_key_id!=nullorenrolled.pq_key_id!=null",
            "!tryself.releasedRaftCutTxn(self.alloc,txn,group_id)",
            "tryself.initialChildMldsa87RequiredTxn(txn,group_id)",
            "receipt.position()catchreturnerror.InitialChildRootReceiptChanged",
            "enrolledKeyRowTxn(txn,group_id,enrolled)",
        ):
            self.assertIn(gate, before)
        self.assertTrue(
            after.startswith("catchreturnerror.InitialChildRootReceiptChanged;}")
        )
        for join in (
            "self.loadStoreHeaderTxn(",
            "current.reporter_incarnation!=proof.reporter_incarnation",
            "fk_initial_retirement.liveKey(",
            "replica.root_generation!=proof.root_generation",
        ):
            self.assertIn(join, after)

    def test_fresh_native_child_proposals_and_preflight_share_activation(self):
        root = ROOT / "antfly/src"
        command = (root / "metadata/fk_generation_publication.zig").read_text()
        gate = function_flow(command, "requiresNativeChildActivation")
        for evidence in (
            "native_child_adoption",
            "native_attestation",
            "native_position",
            "sql_persistence",
        ):
            self.assertIn(f".{evidence}!=null", gate)
        operations = (root / "system_catalog/operations.zig").read_text()
        submit = function_flow(operations, "mutateFkInitialCreate")
        self.assertIn(
            "constnative_initial=command.requiresNativeChildActivation()", submit
        )
        self.assertIn(
            "if(native_initial)ProofPolicy.native_initial_child.version()", submit
        )
        recovery = function_flow(command, "recoveryDecoderVersion")
        self.assertIn(
            "if(self.track_native_lifetime)returnprotocol.native_fk_lifetime_version;",
            recovery,
        )
        self.assertIn(
            "if(plan.track_native_lifetime)protocol.native_fk_lifetime_version",
            recovery,
        )
        self.assertIn(
            "constactivation=@max(proof_minimum,command.recoveryDecoderVersion(0));",
            submit,
        )
        self.assertLess(
            submit.index("ensureDurableDecoderActivation(svc,context,activation)"),
            submit.index("store.preflightFkInitialCreateCommand("),
        )
        store = (root / "metadata/storage/apply_store.zig").read_text()
        apply = function_flow(store, "applyFkInitialCreateTxn")
        self.assertIn(
            "if(command.requiresNativeChildActivation()){"
            "_=tryself.requireTopologyActivationTxn(txn,group_id,"
            "ProofPolicy.native_initial_child.version());",
            apply,
        )

    def test_native_child_bootstrap_authenticates_both_enrolled_proofs(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        produce = function_flow(runtime, "signedInitialChildBootstrap")
        # The owner journals a complete binding before metadata admission.
        # Its exact signed predecessor also has to be in the countersigned receipt.
        issued = produce.index(
            "InitialChildReceipt.fromNativeBootstrap(group_id,action,bootstrap,proof.binding,root)"
        )
        paired = produce.index(
            "receipt.native_attestation.?.sql_binding_mldsa87=proof.signature"
        )
        self.assertLess(issued, paired)
        self.assertLess(paired, produce.index("tryfk.countersignNative(&receipt,pq)"))

        store = (root / "metadata/storage/apply_store.zig").read_text()
        apply = function_flow(store, "applyFkInitialCreateTxn")
        self.assertLess(
            apply.index(
                "requiredOwnerVerifierTxn(txn,group_id,native.binding.identity,"
            ),
            apply.index("contract.verifyNativePq(receipt,verifier)"),
        )
        self.assertIn("native.binding,native.sql_binding_mldsa87)", apply)
        self.assertIn("proof,command.native_child_adoption_mldsa87)", apply)
        stage = function_flow(store, "stageNativeChildBindingTxn")
        self.assertNotIn("encoded==null", stage)
        self.assertLess(
            stage.index("tryself.requireTopologyActivationTxn("),
            stage.index(
                "trysql_relation_boot_wire.Request.decodeDetachedBindingSignature(&encoded)"
            ),
        )
        self.assertLess(
            stage.index(
                "trysql_relation_boot_wire.Request.decodeDetachedBindingSignature(&encoded)"
            ),
            stage.index("tryself.requiredOwnerVerifierTxn("),
        )
        self.assertLess(
            stage.index(
                "requiredOwnerVerifierTxn(txn,group,proof.identity,.sql_binding)"
            ),
            stage.index("proof.verifyPq(verifier,&raw)"),
        )
        self.assertLess(
            stage.index("proof.verifyPq(verifier,&raw)"),
            stage.index("txn.put(key,&raw)"),
        )

    def test_raft_source_publishes_only_a_complete_signature_pair(self):
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        flow = function_flow(runtime, "signRaftIndexSource")
        # The failure path reports signing_failure on the original result.
        # No partial proof may be observable there, including on allocation failure.
        ordered = [
            "view.ack_pq_key_idorelsereturnerror.IndexOwnerReceiptChanged",
            "varnext=result.*;",
            "deferstd.crypto.secureZero(u8,&root.seed)",
            "next.signed_source=trydecision.signRaftSource(",
            "tryself.loadIndexPqSigner(alloc,io,view.identity.root_incarnation,expected)",
            "deferstd.crypto.secureZero(u8,&pq.seed)",
            "next.source_mldsa87=trynext.response().countersign(",
            "result.*=next;",
        ]
        positions = [flow.index(fragment) for fragment in ordered]
        self.assertEqual(positions, sorted(positions))
        self.assertEqual(flow.count("result."), 2)

    def test_fresh_replication_proofs_require_enrolled_countersignatures(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        init = (
            root / "metadata/replication_initialization_attestation.zig"
        ).read_text()
        self.assertNotIn("pub fn signRoot(", init)
        self.assertNotIn("pub fn countersign(", init)
        legacy = function_flow(init, "sign")
        self.assertLess(
            legacy.index(".is_test)@compileError("), legacy.index("returnsignRoot(")
        )
        issue = function_flow(init, "signHybrid")
        ordered = [
            "pq.root_incarnation!=",
            "trysignRoot(",
            "result.mldsa87=trydetached.Family.cdc.sign(",
            "returnresult;",
        ]
        positions = [issue.index(fragment) for fragment in ordered]
        self.assertEqual(positions, sorted(positions))
        for name, action in (
            ("signReplicationSnapshot", "ReplicationInitialization.Proof.signHybrid("),
            ("signedReplicationObservation", ".countersign("),
        ):
            flow = function_flow(runtime, name)
            self.assertLess(flow.index("loadPqIdentity("), flow.index(action))
            self.assertIn("deferstd.crypto.secureZero(u8,&pq.seed)", flow)
        admission = (root / "api/replication_subscription_admission.zig").read_text()
        self.assertIn(
            "attestation.Proof.signHybrid(",
            function_flow(admission, "sealSnapshotPage"),
        )
        store = (root / "metadata/storage/apply_store.zig").read_text()
        verifier = function_flow(store, "groupProofVerifierTxn")
        self.assertLess(
            verifier.index("if(!hybrid)returndenied"),
            verifier.index("groupFloorRequiredTxn("),
        )
        for name in ("requireSubscriptionSignerTxn", "requireReceiptRoot"):
            flow = function_flow(store, name)
            self.assertLess(
                flow.index("subscriptionProofVerifierTxn("), flow.index(".verifyPq(")
            )

    def test_released_root_receipts_stay_frozen(self):
        # The verification tests consume bytes from the released signers.
        # Re-issuing them with today's signer loses compatibility evidence.
        directory = ROOT / "antfly/src/metadata/testdata/v0.3.12"
        for name, expected in {
            "child.json": "203fed834d55b765f3590ab0f36c530492ff7154c53495a5d3a369f5d489afb6",
            "fk.json": "4c255c5bd84120c19a63aa7ab47464bbc2cc0bdaff065536ecb29e47db9be6b8",
            "child-enrollment.batch": "923aa798b384f8c7186517c4e3e4b9582406fe09f4ff55b0edd6fa2c49034fad",
            "fk-ack.batch": "944e9e68188e568ae49a4cec4bedf03073c66e4c19c286bbc28b5cbba63884f9",
            "fk-enrollment.batch": "61c2204578d4c3db48d7d8e6e58b2fb89ea922e45d46434b93d7987c012329d6",
            "fk-committed.batch": "f42461918b8135a19c81e8b8f2b07a7ea713c180d2ad8cc6fcdc851e1ce86b6c",
            "fk-completed.snapshot": "09546ccab72e4c05bfc467b07c4eabfe1b74b954060e292e33b993d3ef4baa8a",
            "fk-pending.snapshot": "f179903dfc143c3c3fe4688580c9a188a2db25caf7192c9b2f237b74e1d87744",
        }.items():
            with self.subTest(name=name):
                self.assertEqual(
                    hashlib.sha256((directory / name).read_bytes()).hexdigest(),
                    expected,
                )

    def test_retained_proof_domains_match_wire_contract(self):
        # Round trips and uniqueness checks still pass if two families swap
        # domains together. Keep the effective ML-DSA contexts and both root
        # domains pinned independently, including Zig's trailing NUL escapes.
        expected = json.loads(
            Path(__file__).with_name("proof_domains.json").read_text()
        )
        root = ROOT / "antfly/src/metadata"
        detached = (root / "detached_proof.zig").read_text()
        domains = function_flow(detached, "domain")
        pairs = re.findall(r'\.(\w+)=>"([^"]+)",', domains)
        self.assertCountEqual([name for name, _ in pairs], expected["mldsa87_context"])
        context = function_flow(detached, "context")
        direct = set()
        for arm in re.findall(r"((?:\.\w+,)*\.\w+)=>self\.domain\(\),", context):
            direct.update(name[1:] for name in arm.split(","))
        self.assertEqual(context.count("=>"), context.count("=>self.domain(),") + 1)
        self.assertIn(
            'inlineelse=>|family|comptimefamily.domain()++"/mldsa87/v1",', context
        )
        for name, domain in pairs:
            with self.subTest(family=name):
                actual = domain if name in direct else domain + "/mldsa87/v1"
                self.assertEqual(actual, expected["mldsa87_context"][name])
        for method, operation in (
            ("signRaw", "root.sign(message,self.context())"),
            ("signWithVerifier", "root.signWithPublic(message,self.context(),public)"),
            ("verifyRaw", "signing.verifyPq(public,message,self.context(),raw)"),
            (
                "verifyEnrolled",
                "signing.verifyPinnedPq(pin,public,message,self.context(),raw)",
            ),
        ):
            self.assertIn(operation, function_flow(detached, method))

        proof = (root / "store_root_attestation.zig").read_text()
        arms = re.findall(r"\.(\w+)=>\.\{([^{}]+)\}", function_flow(proof, "domains"))
        for field, key in (
            ("signature", "root_signature"),
            ("accepted", "root_acceptance"),
        ):
            self.assertCountEqual([name for name, _ in arms], expected[key])
            for name, fields in arms:
                with self.subTest(family=name, field=field):
                    self.assertIn(f'.{field}="{expected[key][name]}",', fields)
        self.assertIn(
            "hash.update(domains.signature);", function_flow(proof, "message")
        )
        self.assertIn(
            "hash.update(domains.accepted);", function_flow(proof, "commitment")
        )

    def test_historical_store_root_families_keep_their_enrollment_floor(self):
        # Uniqueness of domains and the presence of exactly one policy do
        # not catch two valid policies trading places. Such a change would
        # reinterpret retained records at an intermediate decoder version.
        root = ROOT / "antfly/src/metadata"
        source = (root / "store_root_attestation.zig").read_text()
        domains = function_flow(source, "domains")
        expected = {
            "fk_generation": "fk_generation",
            "index_owner": "index_publication",
            "logical_collection": "logical_collection",
            "managed_file": "managed_file",
            "native_restore": "native_restore",
            **{
                f"logical_capture_{kind}": "logical_capture"
                for kind in (
                    "abort_fence",
                    "capacity",
                    "observation",
                    "outbox",
                    "owner",
                    "terminal",
                )
            },
            **{
                f"schema_{kind}": "schema_validation"
                for kind in (
                    "bootstrap",
                    "native",
                    "preparation",
                    "raft",
                    "snapshot_parent",
                )
            },
            "source_apply": "group_floor.replication_receipts",
            "source_physical_ack": "group_floor.replication_receipts",
        }
        arms = re.findall(r"\.(\w+)=>\.\{([^{}]+)\}", domains)
        self.assertCountEqual([name for name, _ in arms], expected)
        for family, fields in arms:
            with self.subTest(family=family):
                policies = re.findall(r"\.policy=\.(\w+)", fields)
                floors = re.findall(r"\.group_floor=\.(\w+)", fields)
                self.assertEqual(
                    policies + ["group_floor." + floor for floor in floors],
                    [expected[family]],
                )
        proof = function_flow(source, "ProofFor")
        self.assertIn("pubconsthybrid_policy=domains.policy;", proof)
        self.assertIn("pubconstgroup_floor=domains.group_floor;", proof)

    def test_enrollment_and_catalog_admission_share_proof_versions(self):
        root = ROOT / "antfly/src"
        registry = "metadata/hybrid_proof.zig"
        # Keep the wire-version expectations in tests independent of the
        # policy mapping. These helper functions live outside Zig test blocks.
        fixtures = {
            ("metadata/fk_initial_retirement_ack.zig", "testHybridRetirement"),
            ("metadata/storage/apply_store.zig", "testIndexAckActivation"),
            ("metadata/storage/apply_store.zig", "testIndexClaimActivation"),
            ("metadata/storage/apply_store.zig", "testRaftSourceAcceptance"),
        }
        source = (root / registry).read_text()
        fields = {t.value for t in tokens(source) if t.value.endswith("_version")}
        versions = {
            name for owner, name in operations(source, fields) if owner == "version"
        }
        # Keep the actual historical thresholds independent of the current
        # registry. A set of referenced protocol names alone misses swaps.
        protocol = "".join(
            token.value
            for token in tokens((root / "metadata/topology_protocol.zig").read_text())
        )
        # The main branch writer and revision gates and the first managed-file
        # operation must never share an activation number after a merge.
        extensions = re.findall(r"pubconst(\w+_version):u16=(\d+);", protocol)
        assigned = [
            (name, int(number)) for name, number in extensions if int(number) >= 282
        ]
        self.assertIn(
            "pubconsttenant_writer_version:u16=relational_retirement_retry_version+1;",
            protocol,
        )
        self.assertIn(("relational_retirement_retry_version", 314), assigned)
        self.assertNotIn(315, {number for _, number in assigned})
        self.assertIn(("entry_catalog_revision_version", 316), assigned)
        self.assertIn(("managed_table_file_version", 317), assigned)
        self.assertIn(("pq_store_root_version", 335), assigned)
        self.assertEqual(len(assigned), len({number for _, number in assigned}))
        for key, bindings in (
            (
                "Policy",
                {
                    "native_restore": ("native_restore_mldsa87_version", 339),
                    "managed_file": ("managed_file_installation_pq_version", 368),
                    "initial_fk_retirement": ("initial_fk_retirement_pq_version", 369),
                    "sql_binding": ("sql_binding_pq_version", 370),
                    "index_publication": ("index_ack_pq_version", 371),
                    "fk_generation": ("fk_generation_pq_version", 373),
                    "native_initial_child": ("native_initial_child_version", 376),
                    "logical_collection": ("logical_collection_pq_version", 378),
                    "logical_capture": ("logical_capture_pq_version", 379),
                    "schema_validation": ("schema_validation_pq_version", 380),
                    "native_reporter": ("native_reporter_pq_version", 384),
                },
            ),
            (
                "GroupFloor",
                {
                    "replication_bootstrap": (
                        "replication_bootstrap_mldsa87_version",
                        340,
                    ),
                    "initial_child": ("initial_child_mldsa87_version", 355),
                    "signed_manifest": (
                        "native_restore_manifest_required_version",
                        356,
                    ),
                    "replication_receipts": (
                        "replication_receipts_mldsa87_version",
                        372,
                    ),
                },
            ),
        ):
            flow = function_flow(
                source[source.index(f"pub const {key} = enum") :], "version"
            )
            self.assertCountEqual(
                re.findall(r"\.(\w+)=>protocol\.(\w+)", flow),
                [(name, field) for name, (field, _) in bindings.items()],
            )
            for field, version in bindings.values():
                self.assertIn(field, versions)
                self.assertIn(f"pubconst{field}:u16={version};", protocol)
        floor_fields = {
            "pqRequiredKey",
            "pq_required_marker",
            "nativeManifestRequiredKey",
            "native_manifest_required_marker",
        }
        observed = []
        for layer in ("metadata", "system_catalog", "storage/hot_standby"):
            for path in (root / layer).rglob("*.zig"):
                name = path.relative_to(root).as_posix()
                if name == registry:
                    continue
                observed.extend(
                    (name, owner, field)
                    for owner, field in operations(
                        path.read_text(),
                        versions | floor_fields | {"enrollment_versions"},
                    )
                    if (name, owner) not in fixtures
                )
        self.assertCountEqual(
            observed,
            [
                (
                    "metadata/catalog_store_root.zig",
                    "activateStoreRootProofDecoders",
                    "enrollment_versions",
                ),
                (
                    "metadata/quepaxa_catalog.zig",
                    "encodeProposalAt",
                    "enrollment_versions",
                ),
            ],
        )
        # Enrollment uses every voter on both backends. A probe failure
        # cannot be treated as an older version or a successful quorum.
        catalog = (root / "metadata/quepaxa_catalog.zig").read_text()
        proposal = function_flow(catalog, "encodeProposalAt")
        self.assertIn(
            "if(std.mem.indexOfScalar(u16,&ProofPolicy.enrollment_versions,"
            "activation.version)!=null){tryself.requireProofDecoders(decoder,.every);}",
            proposal,
        )
        preflight = function_flow(catalog, "requireProofDecoders")
        self.assertIn(
            ".every=>self.peer.requireProofDecoderVersion(version)", preflight
        )
        self.assertIn(
            "error.DecoderProbeUnavailable=>returnerror.MetadataMutationNotApplied,",
            preflight,
        )
        self.assertIn("else=>returnerr,", preflight)

    def test_activation_and_repair_retry_share_native_owner_binding(self):
        # A retry must preserve the same storage owner as the initial page.
        # Direct writer calls skip the descriptor check in commitActivation.
        api = ROOT / "antfly-embedded/src/api"
        writers = {
            "batch",
            "commitBatch",
            "commitBatchWithCancellation",
            "commit_batch",
            "commit_batch_with_cancellation",
        }
        direct = [
            (path.name, owner, method)
            for pattern in (
                "relational_activation*.zig",
                "relational_constraint_recovery*.zig",
            )
            for path in api.glob(pattern)
            for owner, method in operations(path.read_text(), writers)
        ]
        self.assertCountEqual(
            direct,
            [
                (
                    "relational_activation_worker.zig",
                    "commitActivation",
                    "commitBatchWithCancellation",
                )
            ],
        )

    def test_rotation_admission_and_replay_share_decoder_requirements(self):
        root = ROOT / "antfly/src/metadata"
        versions = {
            t.value
            for t in tokens((root / "topology_protocol.zig").read_text())
            if t.value.startswith("managed_file_")
            and "rotation" in t.value
            and t.value.endswith("_version")
        }
        self.assertIn("managed_file_rotation_cutover_pq_version", versions)
        source = (root / "managed_table_file.zig").read_text()
        self.assertEqual(
            Counter(operations(source, versions)),
            Counter(("protocolVersion", name) for name in versions),
        )
        self.assertEqual(
            Counter(operations(source, {"protocolVersion"})),
            Counter({("rotationProtocolVersion", "protocolVersion"): 2}),
        )

    def test_index_adapters_use_the_shared_signature_and_activation_policy(self):
        # Discover new adapters too. Family-specific payloads belong here,
        # direct ML-DSA operations and activation thresholds belong in metadata.
        forbidden = {
            "signWithContext",
            "verifyWithContext",
            "verifyPq",
            "index_ack_pq_version",
        }
        for layer in ("api", "metadata"):
            root = ROOT / "antfly/src" / layer / "relational_index"
            adapters = list(root.rglob("*.zig"))
            self.assertTrue(adapters)
            for path in adapters:
                self.assertEqual(
                    list(operations(path.read_text(), forbidden)), [], path
                )


def declaration_flow(source, signature):
    """Read one formatted Zig function or test, including nested declarations."""
    start = source.index(signature)
    # Limit lexing for the large storage and HTTP modules.
    indent = source[source.rfind("\n", 0, start) + 1 : start].removesuffix("pub ")
    end = source.index("\n" + indent + "}", start) + len(indent) + 2
    return "".join(token.value for token in tokens(source[start:end]))


def function_flow(source, name):
    return declaration_flow(source, f"fn {name}(")


class EncryptionQualificationPolicy(unittest.TestCase):
    def test_read_only_lock_retirement_preserves_begin_authority(self):
        root = ROOT / "antfly/src/api/sql"
        session = (root / "session/session.zig").read_text()
        begin = function_flow(
            session.split("pub const Adapter = struct", 1)[1], "begin"
        )
        self.assertIn("self.registry.beginAdmittedControlled(", begin)
        self.assertIn(
            "self.connection_id,txn_id,if(self.begin_context)|context|context.*else.{})",
            begin,
        )
        self.assertIn("self.admitted=opened.guard;", begin)
        source = (root / "execution/execution.zig").read_text()
        finish = function_flow(source, "finishStatement")
        self.assertIn("owner.onlyAccessShare(id)", finish)
        self.assertIn("tryscope.finish();", finish)
        read = source.split("const ReadLockCompletion = struct", 1)[1]
        checked = function_flow(read, "complete")
        self.assertLess(
            checked.index("tryhasOnlyReadLocks("),
            checked.index("tryscope.retireReadLocks();"),
        )
        release = function_flow(source, "retireReadLocks")
        self.assertIn("Adapter.admissionFor(self.session.owner,id)", release)
        # One execution lease must survive the private native decision and
        # the durable connection detach. Reacquisition can race maintenance.
        acquire = release.index("tryself.coordinator.acquireRollbackExecution(id)")
        borrow = release.index("self.coordinator.borrowed_execution=&lease;")
        seal_read = release.index("&lease,self.coordinator.context,guard)")
        detach = release.index("tryself.finishRetiredRead(id,previous_outcome);")
        self.assertLess(acquire, borrow)
        self.assertLess(borrow, seal_read)
        self.assertLess(seal_read, detach)
        self.assertIn("deferlease.release();", release[acquire:borrow])
        self.assertIn(
            "deferself.coordinator.borrowed_execution=null;", release[borrow:seal_read]
        )
        self.assertEqual(release.count("lease.release()"), 1)
        coordinator = (root / "session/prepared_coordinator.zig").read_text()
        retire = function_flow(coordinator, "retireReadLocks")
        self.assertIn("lease.matches(&server.txn_sessions,id)", retire)
        self.assertNotIn("tryAcquireCommitExecution(", retire)
        self.assertIn("tryexecution.Adapter.hasOnlyReadLocks(", retire)
        self.assertIn(
            "completeScoped(server,user,context,id,&.{},.retire_read,guard)", retire
        )
        seal = function_flow(coordinator, "completeSession")
        self.assertIn("constretire_read=purpose==.retire_read;", seal)
        self.assertLess(
            seal.index("trypurpose.needsLockCohort("),
            seal.index(".attachPreparation("),
        )
        self.assertIn(".intent=purpose.pending(", seal)
        self.assertLess(
            seal.index("if(retire_read)break:deliver;"),
            seal.index("Registry.admit("),
        )
        self.assertIn(
            "sealExternalPlanWithGuard(server.alloc,id,seal,encoded,guard,context)",
            seal,
        )

    def test_retirement_receipts_keep_the_callers_budget_after_native_admission(self):
        root = ROOT / "antfly/src/api"
        sessions = (root / "transactions.zig").read_text()
        coordinator = (root / "sql/session/prepared_coordinator.zig").read_text()
        for route in (
            "recordExternalAdmissionRejection",
            "recordExternalCommitReceipt",
            "recordExternalPreparationReceipt",
            "markExternalPreparationReceiptAcknowledged",
        ):
            with self.subTest(route=route):
                if route == "markExternalPreparationReceiptAcknowledged":
                    method = route
                    self.assertIn(
                        "." + route + "(server.alloc,txn_id,bytes,context)",
                        "".join(token.value for token in tokens(coordinator)),
                    )
                    self.assertIn(
                        "if(!std.mem.eql(u8,retained,expected_seal))returnerror.ExternalTransactionDecisionChanged;",
                        function_flow(sessions, method),
                    )
                else:
                    method = route + "Controlled"
                    self.assertNotIn("." + route + "(", coordinator)
                    self.assertIn("." + method + "(", coordinator)
                flow = function_flow(sessions, method)
                self.assertIn(".lockControlled(context)", flow)
                self.assertIn(".loadSessionCloneControlled(alloc,txn_id,context)", flow)
                self.assertIn(
                    ".persistExternalCandidateControlled(alloc,txn_id,&candidate,expected,null,context)",
                    flow,
                )
        self.assertIn(
            ".loadIntoControlled(alloc,txn_id,context)",
            function_flow(sessions, "loadSessionCloneControlled"),
        )

    def test_sql_command_compiler_selects_the_audited_retirement_cases(self):
        # The run-time audit checks the actual test binary. Catch a stale
        # substring filter before compiling an entire command producer.
        build = (ROOT / "antfly/build/tests.zig").read_text()
        suite = build.split("const sql_command_producer_tests = b.addTest(", 1)[1]
        suite = suite.split("}) |required| sql_command_producer_audit.addArgs", 1)[0]
        selected, required = suite.split("for ([_][]const u8{", 1)
        filters = re.findall(
            r'"([^"]+)"', selected.split(".filters = &.{", 1)[1].split("},", 1)[0]
        )
        names = re.findall(r'"([^"]+)"', required)
        self.assertTrue(any("SQL prepared native retirement" in name for name in names))
        self.assertEqual(
            [name for name in names if not any(f in name for f in filters)], []
        )

    def test_lite_restore_checks_closed_stage_before_every_publication(self):
        source = (ROOT / "antfly-embedded/src/cmd/lite.zig").read_text()
        publish = function_flow(source, "publishRestoreFromSourceFileLocked")
        self.assertNotIn("restoreTempPathAlloc(", publish)
        branches = publish.split("tryrenameFilePath(io,staged.path,out_path);")
        self.assertEqual(len(branches), 3)
        for branch in branches[:-1]:
            self.assertLess(
                branch.index("PrivateRestoreFile.create("),
                branch.index("tryverifyClosedRestore("),
            )
            self.assertTrue(branch.endswith("trybudget.check();"))
        budget = (ROOT / "antfly-embedded/src/common/backup_files.zig").read_text()
        check = function_flow(
            budget[budget.index("pub const LocalBudget = struct") :], "check"
        )
        self.assertIn("tryself.io.checkCancel();", check)
        self.assertIn("returnerror.DeadlineExceeded;", check)
        verify = function_flow(source, "verifyClosedRestore")
        self.assertIn("NativeFile.openClosedCopyWithIo(", verify)
        self.assertIn("actual.eql(key)", verify)
        self.assertIn("recovered.durableSequence()<sequence", verify)
        self.assertIn("trybackup_files.verifySourcePath(", verify)

    def test_lite_rotation_requires_recovery_with_the_selected_recipient(self):
        source = (ROOT / "antfly-embedded/src/cmd/lite.zig").read_text()
        rotate = function_flow(source, "rotateFileKey")
        ordered = (
            "lockWriterPathWithIo(",
            "backup_files.keyringStat(",
            "ring.wrapping_key_id=recipient;",
            "PrivateRestoreFile.create(",
            "copyStableAfliteWithKeys(",
            "max_copy_bytes,&budget)",
            "tryverifyClosedRestore(",
            "report.checkpoint_sequence,null,recipient);",
            "trybackup_files.verifySourcePath(io,ring.path,keyring_stat);",
            "trybudget.check();",
            ".renamePreserve(staged.path,.cwd(),destination,io);",
            "tryconfirmRestorePublicationDurability(io,destination);",
        )
        cursor = 0
        for action in ordered:
            cursor = rotate.index(action, cursor) + len(action)
        self.assertEqual(rotate.count(".renamePreserve("), 1)
        verify = function_flow(source, "verifyClosedRestore")
        self.assertIn(
            "if(recipient)|key_id|if(!std.mem.eql(u8,actual.key_id,key_id))", verify
        )

    def test_private_manifest_replay_is_pinned_through_reauthorization(self):
        embedded = ROOT / "antfly-embedded/src"
        publication = (embedded / "api/backups.zig").read_text()
        ordinary = function_flow(
            publication, "writeFileAbsoluteIfAbsentWithIoAndCancellation"
        )
        self.assertIn(
            "publishFileIfAbsent(alloc,io,path,data,cancellation,null)", ordinary
        )
        create = function_flow(publication, "publishFileIfAbsent")
        checks = (
            "lockFileExclusiveWithCancellation(",
            "replay_digestorelsereturnerror.BackupAlreadyExists",
            "hashFileContentsCancellable(",
            "std.mem.eql(u8,&hash.finalResult(),&expected)",
            "localArtifactStatsEqual(initial,tryparent.statFile(",
            "syncPathAncestorsWithIo(",
            "Publication.writeIfAbsent(",
        )
        positions = [create.index(guard) for guard in checks]
        self.assertEqual(positions, sorted(positions))
        stage = (embedded / "storage/lite/restore_staging.zig").read_text()
        admission = function_flow(stage, "stageInputRestoreBackupWithOptions")
        self.assertIn(
            "if(options.replay_manifestandoptions.source_sha256==null)", admission
        )
        replay = [
            line.partition(".replay_local = ")[2].split("}")[0].strip()
            for line in stage.splitlines()
            if ".replay_local = " in line
        ]
        self.assertGreaterEqual(len(replay), 2)
        self.assertEqual(
            set(replay), {"options.replay_manifest and options.source_sha256 != null"}
        )
        jobs = (ROOT / "antfly/src/api/restore_jobs.zig").read_text()
        for method in (
            "requestFingerprintAlloc",
            "matchesFingerprint",
            "destinationReauthorizationMatches",
        ):
            self.assertIn("req.table_manifest_sha256", function_flow(jobs, method))

    def test_managed_rotation_uses_the_same_admission_before_inspection_and_capture(
        self,
    ):
        server = ROOT / "antfly/src"
        runtime = function_flow(
            (server / "data/runtime.zig").read_text(), "beginManagedReplicaRotation"
        )
        admission = runtime.index("entry.localRotationAdmission(")
        inspection = runtime.index(
            "if(input.inspect_onlyortemplate.cut_index!=0)returnadmission.status;"
        )
        self.assertLess(admission, inspection)
        self.assertLess(inspection, runtime.index("snapshot_registry.resolve("))
        self.assertLess(inspection, runtime.index("pinRotationCapture("))
        authority = function_flow(
            (server / "metadata/managed_table_file.zig").read_text(),
            "localRotationAdmission",
        )
        self.assertIn("self.localCaptureIntent(", authority)
        for commitment in (
            "self.plan",
            "intent.sequence",
            "intent.predecessor_sha256",
            "intent.wrapping_sha256",
        ):
            self.assertIn(
                commitment,
                authority[
                    authority.index("valueAlloc(") : authority.index("defera.free(")
                ],
            )
        self.assertIn("std.crypto.timing_safe.eql([32]u8,expected,binding)", authority)

    def test_private_plan_acquisition_skips_cache_hits_and_competing_publications(self):
        server = ROOT / "antfly/src"
        cache = function_flow(
            (server / "sql/plan_cache.zig").read_text(), "acquireControlled"
        )
        self.assertIn("self.config.managed_literalsorkey.managed_literals", cache)
        self.assertLess(cache.index("privateLiterals("), cache.index("self.find("))
        self.assertEqual(cache.count("self.find("), 2)
        self.assertEqual(cache.count("if(retain)self.find(digest)elsenull"), 2)
        self.assertIn(".erase_on_free=!retain", cache)
        for path in (
            "api/http_server.zig",
            "api/httpx_handler.zig",
            "api/sql/transport/pgwire.zig",
        ):
            self.assertIn(".managed_literals =", (server / path).read_text())

    def test_protected_access_paths_share_policy_boundaries(self):
        sql = ROOT / "antfly-embedded/src/sql"
        binding = (sql / "relation_binding.zig").read_text()
        boundary = function_flow(binding, "restrictsPushdown")
        self.assertIn("self.security_barrierorself.row_filter!=null", boundary)
        for name in (
            "scanColumn",
            "rowPreservingSource",
            "textScan",
            "attachGraphConditionsAt",
        ):
            self.assertIn("node.restrictsPushdown()", function_flow(binding, name))
        access = (sql / "relation_access.zig").read_text()
        self.assertIn("node.restrictsPushdown()", function_flow(access, "lineage"))
        column = function_flow(access, "joinColumn")
        self.assertIn("source.restrictsPushdown()", column)
        self.assertIn("entry.table.isManagedPrivateColumn(column)", column)
        self.assertIn("self.graph.dominates(parent,index)", column)
        program = function_flow(access, "prepareProgram")
        self.assertIn(".public_operands_only=self.join_inputs.len!=0", program)
        joins = function_flow(access, "prepareJoinBounds")
        self.assertIn("!sameDomain(left_column,right_column)", joins)
        self.assertIn("leaf.preserved=key", joins)
        transfer = function_flow(access, "propagatePublicConditions")
        self.assertIn("self.conditions[i].items", transfer)
        self.assertNotIn("request.conditions", transfer)
        self.assertLess(
            transfer.index("facts.observe("), transfer.index("facts.apply(")
        )
        execution = (sql / "relation_runtime.zig").read_text()
        self.assertIn("binding.scanColumn(", function_flow(execution, "publicLineage"))
        for name in ("probeColumns", "columnStatistics"):
            self.assertIn("self.publicLineage(", function_flow(execution, name))

    def test_private_join_pages_only_borrow_public_hashes_inside_the_executor(self):
        embedded = ROOT / "antfly-embedded/src"
        sql = embedded / "sql"
        engine = (sql / "relation_runtime.zig").read_text()
        key = function_flow(engine, "publicJoinColumn")
        for check in (
            "source.operation!=.scan",
            "ins.operation!=.column",
            "self.engine.publicLineage(",
            "table.isManagedPrivateColumn(column)",
        ):
            self.assertIn(check, key)
        prepare = function_flow(engine, "prepareManagedProbe")
        self.assertEqual(prepare.count("self.publicJoinColumn("), 2)
        self.assertIn("self.hash_join.?.candidateKeys(", prepare)
        self.assertIn("cursor.next_managed_probe==null", prepare)
        self.assertIn("access.candidate_limit_per_shard!=0", prepare)
        join = function_flow(engine, "prepareJoin")
        gate = "if(pairedand!sharedandkind!=.leftandkind!=.full)"
        self.assertIn(gate + "tryself.prepareManagedProbe(join)", join)
        owner = (embedded / "storage/lite/protected_column_sql.zig").read_text()
        self.assertIn(
            "if(kind==.blob)returnerror.Forbidden", function_flow(owner, "pull")
        )
        for name in ("scanPage", "hydratePage"):
            page = function_flow(owner, name)
            self.assertLess(page.index("local.mayMatch("), page.index("c.reveal("))
            self.assertIn("c.meter.accountNative(", page)
        catalog = (sql / "catalog.zig").read_text()
        self.assertNotIn("next_managed_probe", function_flow(catalog, "wrappedBy"))
        # The transport can carry approved literals. It cannot take a
        # process-local build table or a dynamic filter from a private plan.
        api = ROOT / "antfly/src/api"
        for path in (
            api / "managed_range_operations.zig",
            api / "sql/execution/managed_relation.zig",
        ):
            source = path.read_text()
            self.assertNotIn("next_managed_probe", source)
            self.assertNotIn("ManagedProbe", source)

    def test_managed_candidate_reads_preserve_grants_and_the_storage_snapshot(self):
        embedded = ROOT / "antfly-embedded/src"
        catalog = (
            (embedded / "sql/catalog.zig")
            .read_text()
            .split("pub const ManagedCandidates = struct", 1)[1]
        )
        order = function_flow(catalog, "plan")
        for check in (
            "table.isManagedPrivateColumn(column)",
            "column.nullable",
            "window>max_rows",
        ):
            self.assertIn(check, order)
        table = (embedded / "storage/lite/protected_documents.zig").read_text()
        opening = function_flow(table, "openRange")
        self.assertLess(
            opening.index("selected.subsetOf(grant.decrypted_fields)"),
            opening.index("Selection.init("),
        )
        self.assertIn(".typed_page_fields=if(candidates)", opening)
        scoring = function_flow(table, "selectPage")
        lookup = function_flow(table, "sparsePage")
        self.assertIn("c.reader.nextTypedPage(", scoring)
        self.assertIn("c.reader.lookupTypedRow(", lookup)
        self.assertIn("selection.requireVersion(", lookup)
        for body in (scoring, lookup):
            for forbidden in (".beginRelationalRows(", "readKey(", "revealPrivate("):
                self.assertNotIn(forbidden, body)
        relation = (embedded / "sql/relation_runtime.zig").read_text()
        self.assertIn(
            "plan.covers(scans)",
            function_flow(relation, "managedCandidates"),
        )
        server = (
            ROOT / "antfly/src/api/sql/execution/managed_relation.zig"
        ).read_text()
        capture = function_flow(server, "captureRange")
        self.assertIn("entry.request.row_goal!=order.count", capture)
        for flow in (
            capture,
            function_flow(relation, "managedCandidates"),
            function_flow((embedded / "sql/runtime.zig").read_text(), "select"),
        ):
            self.assertIn("catalog.Scan.ManagedCandidates.planScan(", flow)
        self.assertIn("projection.publicColumns()", capture)
        self.assertIn("schema.publicProjection(options.public_columns)", opening)
        self.assertIn("projectedFields(s,projection,selected,", opening)
        page = function_flow(server.split("const Range = struct", 1)[1], "readPage")
        self.assertIn("page.count>bound-self.returned_in_slot", page)

    def test_managed_index_access_is_granted_before_sampling_and_rechecked_per_page(
        self,
    ):
        storage = ROOT / "antfly-embedded/src/storage"
        table = (storage / "lite/protected_documents.zig").read_text()
        opening = function_flow(table, "openRange")
        shared = (storage / "lite/protected_column_schema.zig").read_text()
        access = function_flow(shared, "select")
        self.assertLess(
            access.index("granted.iterator("), access.index("schema.indexes[ordinal]")
        )
        self.assertIn("condition.op!=.eq", access)
        self.assertIn("mode==.ordered_equality", access)
        self.assertLess(
            opening.index("IndexAccess.select(schema,grant.readable_indexes,"),
            opening.index("beginRelationalRows("),
        )
        for check in (
            ".allowed_indexes=indexes.names()",
            ".primary_ordered_equality=indexes.names().len!=0",
            ".read_indexes=indexes.ordinals",
        ):
            self.assertIn(check, opening)
        embedded = (storage / "lite/protected_column_sql.zig").read_text()
        adapter = function_flow(embedded, "open")
        self.assertLess(
            adapter.index("IndexAccess.select(schema,self.grant.readable_indexes,"),
            adapter.index("openRelationalReadSessionAtSnapshot("),
        )
        self.assertIn(".relational_index_access=.{.names=indexes.names()", adapter)
        self.assertIn(".primaryelseif(req.primary_order", adapter)
        self.assertIn("(scoresorelsesession).indexName()!=null", adapter)
        storage_open = function_flow(
            (storage / "db/db.zig").read_text(), "openRelationalReadSessionAtSnapshot"
        )
        self.assertIn(
            ".allowed_indexes=if(access)|scope|scope.nameselsenull", storage_open
        )
        self.assertIn(".primary_ordered_equality=ordered_equality", storage_open)
        self.assertIn("parsed.value.auto_indexand!ordered_equality", storage_open)
        page = function_flow(
            table.split("pub const RangeCursor = opaque", 1)[1], "next"
        )
        self.assertIn("c.read_indexes.subsetOf(grant.readable_indexes)", page)
        physical = function_flow(
            (storage / "db/relational/rows/rows.zig").read_text(), "openSnapshot"
        )
        self.assertLess(
            physical.index("request.allowsIndex(candidate.name)"),
            physical.index("jobs.statusWithOwnership(&read,candidate.index"),
        )
        self.assertNotIn("candidates==nulland!at_most_one", opening)
        self.assertIn(
            "request.auto_indexand!request.primary_ordered_equality", physical
        )
        hydration = function_flow(
            (storage / "db/relational/rows/rows.zig").read_text(), "lookupRowFormat"
        )
        for condition in (
            "!self.done",
            "self.typed_page_fields==null",
            "self.exact_index_tuple==null",
            "if(scored_index)self.owned_lower",
            "if(scored_index)self.owned_upper",
        ):
            self.assertIn(condition, hydration)
        self.assertIn("has_rangeorequality_count!=candidate.tuple.keys.len", physical)
        self.assertIn("exclusiveSuccessor(primary_lower,primary_upper)", physical)
        # Both sampling and execution must seek the selected primary span.
        self.assertEqual(physical.count("tuple_bounds.intersectPrimary("), 2)
        for bound in ("lower", "upper"):
            self.assertIn(
                f".owned_{bound}=if(retain_primary_spanandselected_index!=null)primary_{bound}",
                physical,
            )

    def test_managed_work_follows_the_snapshot_through_filters_and_wrappers(self):
        embedded = ROOT / "antfly-embedded/src"
        sql = embedded / "sql"
        engine = ROOT / "antfly/src"
        native = (embedded / "storage/lite/protected_documents.zig").read_text()
        opened = function_flow(native, "openRange")
        self.assertIn("order.validProjection(options.public_columns)", opened)
        next_page = function_flow(native, "next")
        self.assertIn("budget.resolve_primary_end=true", next_page)
        self.assertLess(
            next_page.index("budget.resolve_primary_end=true"),
            next_page.index("c.selectPage(a,budget)"),
        )
        primary = function_flow(
            (embedded / "storage/db/relational/rows/rows.zig").read_text(),
            "nextPageFormat",
        )
        self.assertIn(
            "!row_deferredandself.index==nullandbudget.resolve_primary_end", primary
        )
        self.assertIn("cursor.seekAtOrAfter(bound)", primary)
        for executor in ("runtime", "relation_runtime"):
            self.assertIn(
                ".managedCandidateOutputs(", (sql / f"{executor}.zig").read_text()
            )
        self.assertIn(
            "measure(page,page.rows.len)", function_flow(native, "selectPage")
        )
        cursor = native.split("pub const RangeCursor = opaque", 1)[1]
        self.assertIn("measure(native,0)", function_flow(cursor, "next"))
        runtime = (engine / "data/runtime.zig").read_text()
        retained = function_flow(runtime, "streamRetainedManagedRange")
        self.assertLess(
            retained.index("request.retainedInputBytes()"),
            retained.index("captureManagedRange("),
        )
        release = function_flow(
            runtime.split("const RangeLease = struct", 1)[1], "close"
        )
        self.assertLess(
            release.index("cursor.close()"), release.index("charge.release()")
        )
        self.assertIn("proof.work=page.work", retained)
        self.assertIn(".records=request_page.records", retained)
        relation = (engine / "api/sql/execution/managed_relation.zig").read_text()
        self.assertIn(
            "range.meter.remaining=&set.work_budget",
            function_flow(relation, "openStatement"),
        )
        delivery = function_flow(
            relation.split("const Range = struct", 1)[1], "readPage"
        )
        self.assertLess(
            delivery.index("self.meter.account("), delivery.index("if(more)")
        )
        self.assertIn("self.meter.remaining.nextRecords()", delivery)
        point = function_flow(relation, "open")
        self.assertLess(
            point.index("point.admitRead(request.managed_budget)"),
            point.index("root.server.readManagedRelationalPoint("),
        )
        self.assertLess(
            point.index("root.server.readManagedRelationalPoint("),
            point.index("point.accountRead()"),
        )
        self.assertIn(
            "self.own_work_budget.nextRecords()", function_flow(relation, "admitRead")
        )
        wrapped = function_flow((sql / "catalog.zig").read_text(), "wrappedBy")
        self.assertIn("result.managed_meter=self.managed_meter", wrapped)
        for name in ("runtime", "relation_runtime", "read_stream"):
            entry = (sql / f"{name}.zig").read_text()
            self.assertIn("meter.remaining.constrain(", entry)
            self.assertIn("withManagedBudget(", entry)

    def test_migration_adapters_use_common_archive_and_inventory_handoffs(self):
        e2e = ROOT.parent / "e2e/antfly"
        archive = (e2e / "archive_operation.py").read_text()
        self.assertIn("portable_archive", archive)
        self.assertIn("fixture-lose", archive)
        for name in ("test_backup_restore.py", "standby_migration.py"):
            self.assertIn("handoff_archive(", (e2e / name).read_text())
        voter = (e2e / "voter_qualification.py").read_text()
        self.assertIn("operate_detached,", voter)
        detached = (e2e / "detached_operation.py").read_text()
        for requirement in (
            'operation="recover"',
            "spec=recovery_spec(",
            "keyring=successor,",
            'assert confirmed == recovered["evidence"]["verify"]',
            'assert not confirmed["retirement_authorized"]',
        ):
            self.assertIn(requirement, detached)
        self.assertGreaterEqual(voter.count("qualify_directory_inventory("), 2)
        inventories = (e2e / "retained_root.py").read_text()
        self.assertIn("qualify_inventory_operation(", inventories)
        self.assertIn('operation="reconcile"', inventories)

    def test_all_storage_modes_exercise_real_generation_leases(self):
        src = ROOT / "antfly/src"
        owner = (src / "storage/kernel_owner_test.zig").read_text()
        standby = (src / "api/standby_reader_test.zig").read_text()
        fixture = (src / "storage/retained_grant_fixture.zig").read_text()

        # Process tests can observe rows and policy failures, but only the
        # retained owner can prove the original key generation stayed pinned.
        for backend, heading, helper, prefix in (
            (
                "raft",
                "opaque protected Raft snapshot authenticates the cut and rekeys the cold recipient",
                "checkRaftEnrollment",
                "",
            ),
            (
                "quepaxa",
                "opaque protected QuePaxa encrypted readers survive interrupted learner enrollment",
                "checkQuePaxaEnrollment",
                "true,",
            ),
        ):
            calls = declaration_flow(owner, f'test "{heading}"')
            for mode in ("document", "relational"):
                self.assertIn(f"try{helper}({prefix}.{mode});", calls)
            flow = function_flow(owner, helper)
            self.assertIn("tryreads.open(&donor,mode);", flow)
            self.assertIn(f"tryreads.drain(.{backend},", flow)
            self.assertLess(
                flow.index("reads.drain("), flow.index("RetainedDonorReads.reclaim(")
            )
            self.assertLess(
                flow.index("RetainedDonorReads.reclaim("),
                flow.index("RetainedDonorReads.verifyReplacement("),
            )
        readers = owner.split("const RetainedDonorReads = struct", 1)[1]
        drain = function_flow(readers, "drain")
        self.assertIn("tryself.grant.revokePending(", drain)
        self.assertIn("self.registry.disconnectScoped(", drain)
        self.assertIn("tryself.expectSnapshots(0)", drain)
        stats = function_flow(readers, "expectSnapshots")
        self.assertIn("self.provider.readStats()", stats)
        self.assertIn("expectEqual(self.store_id,stats.store_id)", stats)
        self.assertIn("expectEqual(count,stats.retained_snapshots)", stats)
        calls = declaration_flow(
            (src / "api/table_reads.zig").read_text(),
            'test "protected owner-local statement pins across storage.hot_standby replay and promotion"',
        )
        setup, run, checks = calls.partition(
            'try@import("standby_reader_test.zig").run(&routed);'
        )
        self.assertIn(".prepare_for_read=tracker.iface()", setup)
        self.assertTrue(
            run, "standby reader fixture is disconnected from its release test"
        )
        self.assertIn("trystd.testing.expect(tracker.begins>0);", checks)
        self.assertIn("trystd.testing.expectEqual(0,tracker.active);", checks)
        self.assertIn(
            "trystd.testing.expectEqual(tracker.begins,tracker.ends);", checks
        )
        for mode in ("document", "relational"):
            self.assertIn(f"tryrunMode(route,.{mode});", function_flow(standby, "run"))
        promotion = function_flow(standby, "runMode")
        self.assertIn("trygrant.revokePending(", promotion)
        for flow in (drain, promotion):
            self.assertIn("retained_fixture.expireCursor(", flow)
            self.assertLess(flow.index("expireCursor("), flow.index("expired.deinit()"))
        expired = function_flow(fixture, "expireCursor")
        self.assertIn("registry.expire(expires_ns,", expired)
        self.assertIn("error.RetainedReadExpired,pending.validate(", expired)
        self.assertIn("error.Canceled,view.nextControlled(", expired)
        self.assertIn("tryexpectKey(&prior,", promotion)
        self.assertIn("error.HAReadRequiresPrimary", promotion)
        self.assertLess(
            promotion.rindex("borrow.deinit()"),
            promotion.rindex("tryexpectKey(&prior,"),
        )
        revoke = function_flow(fixture, "revokePending")
        self.assertLess(
            revoke.index("removePermissionFromUser("),
            revoke.index("addPermissionToUser("),
        )
        self.assertEqual(revoke.count("expectError(error.Forbidden,self.confirm())"), 2)
        self.assertIn("expectError(error.RetainedReadExpired,pending.validate(", revoke)

    def test_interrupted_and_archived_generations_reach_the_owner_checks(self):
        src = ROOT / "antfly/src"
        owner = (src / "storage/kernel_owner_test.zig").read_text()
        transfer = (src / "storage/quepaxa_enrollment_fixture.zig").read_text()
        standby = (src / "api/standby_reader_test.zig").read_text()

        # Both interruption points must reach the live borrow before the
        # learner publishes the retry. The native test checks pin counts.
        enrollment = function_flow(owner, "checkQuePaxaEnrollment")
        self.assertIn(".observe=RetainedDonorReads.InterruptedRead.observe", enrollment)
        self.assertLess(
            enrollment.index("enrollment.installCheckpoint("),
            enrollment.index("tryinterrupted.expectWithheld()"),
        )
        install = function_flow(transfer, "installCheckpoint")
        for stage in ("short_read", "abandoned_prepare"):
            self.assertLess(
                install.index(f"tryprobe.observe(probe.context,.{stage})"),
                install.index("trysnapshot.promote()"),
            )

        # The archive has to outlive local collection and be checked while
        # the old key is still available, before reopening the new primary.
        flow = function_flow(standby, "runMode")
        steps = [
            "copyNativeDirectoryWithIntegrityUsingIo(",
            "trycollect(root,1)",
            "tryrecoverRetained(",
            'tryarchive.dir.deleteTree(io,"gen-a")',
            'trytmp.dir.deleteFile(io,"a.json")',
            "tryreopenPromotion(",
        ]
        positions = [flow.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        recovery = function_flow(standby, "recoverRetained")
        self.assertIn("common_backup_files.verifyDirectoryKey", recovery)
        self.assertIn("expectError(error.Unavailable,verify(", recovery)
        self.assertIn("ha.Standby.open(", recovery)
        self.assertIn("tryrecoverTable(", recovery)

    def test_statement_ladder_requires_unique_declared_zig_test_names(self):
        # A partial name can match a different test after a rename. Check
        # declarations before paying for the release build. The runner still
        # has to execute each named test and report a passing outcome.
        zig = ROOT.parent
        ladder = (zig.parent / "scripts/ci/zig-statement-ladder.sh").read_text()
        # Each call is one logical command, regardless of continuations.
        calls = re.findall(
            r'(?m)^[ \t]*require_tests_passed "\$reports/(\w+)\.log" (.+)$',
            ladder.replace("\\\n", " "),
        )
        self.assertCountEqual(
            [log for log, _ in calls], ["cli", "recovery", "component"]
        )
        required = []
        for log, arguments in calls:
            if log == "component":
                expansion = '${release_checks[@]+"${release_checks[@]}"}'
                self.assertIn(expansion, arguments)
                arguments = arguments.replace(expansion, "")
            names = shlex.split(arguments)
            self.assertTrue(names, log)
            required.extend(names)
        release = ladder.split("release_checks+=(", 1)[1].split("\n    )", 1)[0]
        required.extend(shlex.split(release))
        self.assertEqual(
            [key for key, count in Counter(required).items() if count > 1], []
        )
        declarations = Counter()
        pattern = re.compile(rb'(?m)^[ \t]*test[ \t]+"([^"\n]+)"')
        for path in first_party_sources(zig, set()):
            declarations.update(pattern.findall(path.read_bytes()))
        self.assertEqual(
            {name: n for name in required if (n := declarations[name.encode()]) != 1},
            {},
        )

    def test_ci_checks_cli_and_selected_catalog_recovery(self):
        workflow = (ROOT.parents[1] / ".github/workflows/zig-tests.yml").read_text()
        job = workflow.split(
            "name: Verify CLI compilation and catalog checkpoint recovery", 1
        )[1].split("\n      - name:", 1)[0]
        for part in (
            "zig build antfly quepaxa-successor-reconciliation-test antfly-metadata-scope-retirement-test",
            "-Dlocal-inference=false",
            "-Dstrip=true",
            "-j1",
            "--summary all",
            'tee "$log"',
            'python3 -B - "$log"',
            "from recovery.encryption_qualification import CATALOG_RECOVERY_TESTS",
            "from recovery.zig_evidence import require_passes",
            "require_passes(log, CATALOG_RECOVERY_TESTS)",
        ):
            self.assertIn(part, job)
        # These filters select the native proof readers and the counted
        # publication writer in the same catalog build as cold scope recovery.
        metadata = (ROOT / "antfly/build/metadata_tests.zig").read_text()
        scope = metadata.split("const scope_retirement_tests = b.addTest(", 1)[1].split(
            "\n    });", 1
        )[0]
        for name in ("SQL scope retirement", "SQL native generation retirement"):
            self.assertIn(f'"{name}"', scope)
        self.assertIn("scripts/fixtures/quepaxa_catalog.py", workflow)
        self.assertGreaterEqual(
            workflow.count("scripts/test_quepaxa_catalog_restart.py"), 2
        )

    def test_ci_reconciles_both_bounded_statement_proof_profiles(self):
        workflow = (ROOT.parents[1] / ".github/workflows/zig-tests.yml").read_text()
        job = workflow.split("name: Check bounded statement activation", 1)[1].split(
            "\n      - name:", 1
        )[0]
        for part in (
            "zig build antfly-statement-proof-scale-test",
            "-Dlocal-inference=false",
            "-Dstrip=true",
            "--summary all",
            'tee "$log"',
            'python3 -B - "$log"',
            "from recovery.encryption_release import activation_checks",
            "activation_checks(log)",
        ):
            self.assertIn(part, job)

    def test_release_ladder_retains_drill_inputs_and_logs_both_pins(self):
        ladder = (ROOT.parents[1] / "scripts/ci/zig-statement-ladder.sh").read_text()
        block = ladder.split(
            'if [[ -n "${ANTFLY_QUALIFY_ENCRYPTED_VOLUMES:-}" ]]; then', 1
        )[1].split("\n        fi", 1)[0]
        steps = (
            'cp bench/consensus/hosted_catalog_recovery.py "$reports/hosted_catalog_recovery.py"',
            "print(fixture_digest())",
            "fixtures_sha256=$fixtures_sha256",
            '-B -m recovery.encryption_release --binary "$ANTFLY_BIN"',
            '--fixtures-sha256 "$fixtures_sha256"',
            '> "$reports/encryption-release.json"',
            '-B - "$reports" "$fixtures_sha256"',
            "digest = retained_report_digest(",
            'root / "encryption-release.json", root / "hosted_catalog_recovery.py", sys.argv[2]',
            "report_sha256={digest}",
        )
        positions = [block.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        self.assertNotIn("--enrollment-driver", block)

    def test_encrypted_reader_checks_share_the_pq_release_ladder(self):
        ladder = (ROOT.parents[1] / "scripts/ci/zig-statement-ladder.sh").read_text()
        for name in (
            "antfly-statement-proof-scale-test",
            "antfly-storage-owner-test",
            "antfly-api-restore-owner-test",
            "antfly-retained-graph-db-test",
            "antfly-api-mcp-auth-test",
            "antfly-raft-storage-test",
            '-Dtest-filter="QuePaxa slot admission rejects replaced successor"',
            '-Dtest-filter="QuePaxa inherited statement replay"',
            "capi-cypher-test",
            "docstore-row-heap-test",
            "antfly-common-secrets-test",
            "vector-migration-test",
            "antfly-graph-metric-contract-test",
            "antfly-storage-protection-test",
            "antfly-metadata-relational-topology-test",
            "db context sources evaluate antfly filter trees with storage row filters",
            "metadata raft apply store atomically fences table replacement during a range transition",
            "graph read ownership fences detached encrypted roots through final storage close",
            "graph read ownership drains before the manager and its resource budget disappear",
            "core close retires cached text readers before draining a recovery-fenced store",
            "docstore close drains the final statement fork and row heap probe before releasing storage",
            "secret record keyring erases parsed chunks after successful and interrupted decoding",
            "source vector migration checks a resumed private stage against the acknowledged length",
            "distributed graph metric post processing applies max results after filter and order decoder ownership failures",
            "distributed txn acknowledgement windows enforce direct proof authority through reply decoding",
            "distributed txn acknowledgement windows reject compact or revoked owner replies before serialization",
            "distributed reachable pins owner pages across cycles, exclusions and incoming edges",
            "metadata route authority client bounds and strictly decodes statement grants and split deliveries",
            "retained graph statement cut owns its physical root until the last fork and rejects a restored alias",
            "retained read client search cohort retains protected storage only with a captured ranked snapshot",
            "capi embedded graph and SQL retain protected physical snapshots across aliases and expiry",
            "raw graph opaque lease retains the actual gate and releases failed ownership allocation",
            "restore owner canceled empty voter fences encrypted posting WAL before release and retries the same receipt",
            "db encrypted posting vector WAL close seals both native and imported sidecars without changing mutation authority",
            "IndexManager encrypted vector WAL idle publication ignores busy and superseded writers",
            "IndexManager encrypted vector WAL rollover preserves retained readers across canceled checkpoint and retry",
            "enrolled HBC posting WAL authenticates sealed extents, active snapshot cuts and checkpoint controls",
            "vector block reuse binds retained readers staged blocks and WAL to the storage owner",
            "antfly-storage-hot-standby-test",
            "antfly-api-ranked-cohort-test",
            "statement hybrid scale authenticates 4096 placements across a cold checkpoint",
            "statement hybrid scale authenticates 4096 placements across a cold QuePaxa checkpoint",
            "opaque protected Raft snapshot authenticates the cut and rekeys the cold recipient",
            "opaque protected QuePaxa encrypted readers survive interrupted learner enrollment",
            "protected owner-local statement pins across storage.hot_standby replay and promotion",
            "storage.hot_standby seed verification retains the parent identity after a durable timeline switch",
        ):
            self.assertIn(name, ladder)
        self.assertIn("-B -m recovery.encryption_release", ladder)
        self.assertIn('--component-log "$reports/component.log"', ladder)
        self.assertIn(
            "multi raft learner retries do not rematerialize an immutable checkpoint above the retained tail",
            ladder,
        )
        self.assertRegex(
            ladder,
            r'cat [^\n]*"\$reports/recovery\.log" >> "\$reports/component\.log"',
        )
        self.assertIn(
            '-Dstatement-test-faults="$test_faults" -Dstrip=true -j1 --summary all',
            ladder,
        )
        build = (ROOT / "antfly/build/tests.zig").read_text()
        restore = build.split("const restore_owner_tests = b.addTest(", 1)[1].split(
            'b.step("antfly-api-restore-owner-test"', 1
        )[0]
        data = (ROOT / "antfly/build/data_tests.zig").read_text()
        defaults = data.split("const lib_data_runtime_default_filters =", 1)[1].split(
            "const lib_data_runtime_tests =", 1
        )[0]
        for name in (
            "QuePaxa inherited statement replay",
            "QuePaxa slot admission rejects replaced successor",
            "raft model encrypted statement replacement",
        ):
            self.assertIn(f'"{name}"', defaults)
        api = (ROOT / "antfly/build/api_tests.zig").read_text()
        auth = api.split("const mcp_auth_filters =", 1)[1].split(";", 1)[0]
        self.assertIn('"MCP restore forwards destination policy"', auth)
        adapter = ROOT / "antfly/src/api_http_runtime_test_root.zig"
        self.assertIn('@import("api/protocol_adapters.zig")', adapter.read_text())
        self.assertIn('"restore owner canceled empty voter"', restore)


class QueryAuthorizationPolicy(unittest.TestCase):
    def test_ranked_planning_uses_the_reader_analysis_lease(self):
        root = ROOT / "antfly-embedded/src/storage/db"
        db = (root / "db.zig").read_text()
        search = (root / "query/search_exec.zig").read_text()
        # Only the three kernel probes have no execution control. A new
        # request path must use the cancellable reader or an existing pin.
        for name in ("searchTextKernel", "textKernelTermStats", "countTextKernel"):
            self.assertEqual(function_flow(db, name).count(".lockAnalysisShared("), 1)
        self.assertEqual(db.count(".lockAnalysisShared("), 3)
        self.assertNotIn(".lockAnalysisShared(", search)
        for source in (db, search):
            self.assertNotIn(".analysis_mutex.lockShared(", source)
        for source, name, admission in (
            (db, "captureTextReaderLocked", "acquireAnalysisEntry("),
            (search, "searchTextQueryScoped", "acquireAnalysisEntries("),
        ):
            body = function_flow(source, name)
            self.assertLess(
                body.index(admission), body.index("proveTextQueryAccessPathsLocked(")
            )
            self.assertNotIn("planFullTextLexicalAccessPathAlloc(", body)
        for name in ("proveTextFieldAccessPath", "proveOptionalTextFieldAccessPath"):
            body = function_flow(search, name)
            self.assertIn("planFullTextLexicalAccessPathLocked(", body)
        shared = function_flow(search, "acquireAnalysisEntry")
        self.assertIn(".analysis_mutex.lockSharedChecked(", shared)
        for field in ("cancellation", "worker_stop", "deadline_ns"):
            self.assertIn(f"control.{field}", shared)
        self.assertIn("retainShared(", function_flow(search, "lockAnalysis"))

    def test_pgwire_portals_confirm_authority_after_the_last_catalog_wait(self):
        source = (ROOT / "antfly/src/api/sql/transport/pgwire.zig").read_text()

        def method(owner, name):
            body = source.split(f"const {owner} = struct", 1)[1]
            return function_flow(body, name)

        confirm = method("Credential", "confirmReadRevision")
        self.assertIn("tryself.validate();", confirm)
        self.assertIn(
            "if(!std.meta.eql(admitted,self.readRevision()))returnerror.Forbidden;",
            confirm,
        )
        # A native graph or join can have bindings without a managed table.
        # Every portal checks the same credential and grant generation before
        # advancing either hint or returning a suspended mutation result.
        retained = method("RetainedRead", "check")
        self.assertLess(
            retained.index("tryself.requireTemporaryOwner("),
            retained.index("tryself.checkInContext("),
        )
        context = method("OwnedRead", "validationContext")
        self.assertLess(
            context.index(
                "if(!self.detached)if(self.native_adapter.context.deadline_ns)|initial|{"
                "context.deadline_ns=@min(context.deadline_nsorelseinitial,initial);"
                "context.ensureDeadlineActive()"
            ),
            context.index("tryself.retained.requireTemporaryOwner("),
        )
        for delivery in ("validateCursor", "checkPageAccess"):
            body = method("OwnedRead", delivery)
            self.assertLess(
                body.index("constcontext=tryself.validationContext("),
                body.index("tryself.validateSqlPolicies(alloc,context,"),
            )
        check = method("RetainedRead", "checkInContext")
        self.assertIn(
            "if(!std.meta.eql(self.temporary_owner,admitted.sql_relation_owner))"
            "returnerror.SqlTemporaryRelationNotOwned;",
            check,
        )
        self.assertTrue(
            check.endswith(
                "}trycredential.confirmReadRevision(revision);"
                "tryrequest.check();"
                "context.ensureDeadlineActive()catch|err|returnrequestError(request,err);"
                "self.validated=revision;self.validated_stamp=cut.stamp;}"
            )
        )
        self.assertTrue(
            method("RetainedMutation", "check").endswith(
                ";trycredential.confirmReadRevision(self.revision);}"
            )
        )

    def test_inference_reuses_table_admission_through_retries_and_final_delivery(self):
        api = ROOT / "antfly/src/api"
        sources = (
            (api / "httpx_handler.zig")
            .read_text()
            .split("const GatewaySources = struct", 1)[1]
        )
        self.assertIn("tryself.admitTable();", function_flow(sources, "lookupMany"))
        self.assertIn(
            "if(self.admission==null)self.admission=ApiHttpServer.ManagedReadFence.agent(",
            function_flow(sources, "admitTable"),
        )
        self.assertIn("trylive.checkAgent();", function_flow(sources, "checkTable"))
        self.assertIn(".check_fn=checkTable", function_flow(sources, "port"))
        for method in ("reset", "release"):
            self.assertNotIn(".admission=", function_flow(sources, method))
        gateway = (api / "inference_gateway.zig").read_text()
        self.assertIn(
            "execution.release(executePrepared(",
            function_flow(gateway, "executeBounded"),
        )
        self.assertIn(
            "tryoptions.sourceControl().check();",
            function_flow(gateway, "executeResolved"),
        )
        self.assertIn(
            "returnoptions.release(ctx.json(",
            function_flow(gateway, "batchWithSources"),
        )
        stream = gateway.split("const SourceStream = struct", 1)[1]
        self.assertIn(
            "self.authorization.check()catchreturnnull;",
            function_flow(stream, "checked"),
        )
        for event in ("start", "write", "close"):
            with self.subTest(event=event):
                callback = function_flow(stream, event)
                self.assertLess(
                    callback.index("checked(raw)"), callback.index(f"out.{event}")
                )
        for path in ("executeResolvedImpl", "forward", "forwardEndpoint"):
            with self.subTest(path=path):
                send = function_flow(gateway, path)
                self.assertIn("SourceStream{.authorization=", send)
                self.assertIn("delivery.sink()", send)

    def test_retrieval_checks_cached_hits_failed_calls_and_all_batch_members(self):
        api = ROOT / "antfly/src/api"
        source = (api / "retrieval_agent.zig").read_text()
        for method in ("runQuery", "scanKeyPage", "probeIncomingEdges"):
            with self.subTest(method=method):
                call = function_flow(source, method)
                before, after = call.split("catch|err|returnself.failedRead(err);")
                self.assertIn("tryself.authorization.check();", before)
                self.assertIn("tryself.authorization.check();", after)
        self.assertIn(
            "self.authorization.check()catch|denied|returndenied;",
            function_flow(source, "failedRead"),
        )
        self.assertIn(
            "tryauthorization.check();returnhits;",
            function_flow(source, "cachedProbeResults"),
        )
        self.assertEqual(
            list(operations(source, {"runQuery"})),
            [("readQueryEvidence", "runQuery")],
        )
        self.assertIn(
            "returnqueryEvidence(arena,encoded);",
            function_flow(source, "readQueryEvidence"),
        )
        batch = function_flow(source, "queryEvidence")
        self.assertIn(
            "for(batch.responsesorelse&.{})|response|{"
            "if(response.status==401orresponse.status==403)returnerror.Forbidden;",
            batch,
        )
        self.assertIn("if(failed)returnerror.ReadUnavailable;returnbatch;", batch)
        researchers = function_flow(
            (api / "research_agent.zig").read_text(), "runResearchers"
        )
        self.assertIn(
            "if(retrieval_agent.isReadPolicyError(err))returnerr;", researchers
        )

    def test_agent_events_responses_and_checkpoints_keep_admitted_authority(self):
        api = ROOT / "antfly/src/api"
        retrieval = (api / "retrieval_agent.zig").read_text()
        research = (api / "research_agent.zig").read_text()
        jobs = (api / "research_jobs.zig").read_text()
        event = function_flow(retrieval, "emitValue")
        before, after = event.split("self.emit_json_fn(")
        self.assertIn("tryauthorization.check();", before)
        self.assertIn("tryauthorization.check();", after)
        self.assertIn(
            ".authorization=runner.authorization,",
            function_flow(retrieval, "executeLowered"),
        )
        self.assertIn(
            "encodeAgentResult(alloc,live.authorization,format,result)",
            function_flow(retrieval, "finishAgentResult"),
        )
        self.assertIn(
            ".authorization=authorization,", function_flow(retrieval, "encodeSse")
        )
        release = function_flow(retrieval, "releaseResponse")
        self.assertIn("errdeferalloc.free(response.body);", release)
        self.assertIn("tryself.authorization.check();", release)
        dispatch = function_flow(retrieval, "executeInternal")
        self.assertIn("returnrunner.releaseResponse(alloc,response);", dispatch)
        stream = function_flow(research, "execute")
        self.assertIn("if(retrieval_agent.abortsDerivation(err))returnerr;", stream)
        terminal = function_flow(retrieval, "abortsDerivation")
        self.assertIn("isReadPolicyError(err)", terminal)
        for name in ("Canceled", "Cancelled"):
            self.assertIn(f"err==error.{name}", terminal)
        reject = "if(abortsDerivation(err))returnerr;"
        self.assertIn(reject, function_flow(retrieval, "failAgentResult"))
        tools = function_flow(retrieval, "executeModelTools")
        for step in ("plan_step", "search_step"):
            self.assertIn(
                "catch|err|{" + reject + f"trylive.completeStep(step_index,{step});",
                tools,
            )
        self.assertEqual(stream.count("query_runner.releaseResponse("), 2)
        for name in ("advanceClaimed", "advanceRetrievalClaimed"):
            with self.subTest(name=name):
                flow = function_flow(jobs, name)
                self.assertIn(".forRelease(query_runner)", flow)
        self.assertIn("runner.authorization.check()", function_flow(jobs, "forRelease"))

    def test_agent_tool_dispatch_rechecks_live_authorization(self):
        api = ROOT / "antfly/src/api"
        runner = (
            (api / "retrieval_agent.zig")
            .read_text()
            .split("pub const QueryRunner = struct {", 1)[1]
            .split("pub const GenerationRunner", 1)[0]
        )
        tools = {
            "run_query": ("runQuery", "self.vtable.run_query("),
            "build_query": ("buildQuery", "build(self.ptr,"),
            "scan_key_page": ("scanKeyPage", "fn_ptr("),
            "probe_incoming_edges": ("probeIncomingEdges", "fn_ptr("),
            "prepare_web_search": ("prepareWebSearch", "prepare(self.ptr,"),
            "web_search": ("searchWeb", "search(self.ptr,"),
            "fetch_url": ("fetchUrl", "fetch(self.ptr,"),
        }
        vtable = runner.split("pub const VTable = struct {", 1)[1].split("};", 1)[0]
        fields = re.findall(r"(?m)^        (\w+):", vtable)
        self.assertCountEqual(fields, [*tools, "authorize_query"])
        self.assertIn(
            "tryself.authorization.check()", function_flow(runner, "authorizeQuery")
        )
        for field, (method, dispatch) in tools.items():
            with self.subTest(method=method):
                flow = function_flow(runner, method)
                self.assertIn("self.vtable." + field, flow)
                before, after = flow.split(dispatch)
                self.assertIn("tryself.authorization.check()", before)
                self.assertIn("tryself.authorization.check()", after)
        for name in ("http_server.zig", "httpx_handler.zig"):
            serving = (api / name).read_text()
            self.assertIn("ManagedReadFence.generationControl(admission)", serving)
            self.assertIn("agentJobReadable(", serving)

    def test_a2a_tasks_inherit_the_admitted_agent_read_scope(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        contract = (api / "server_contract.zig").read_text()
        self.assertIn('const server_contract = @import("server_contract.zig");', server)
        for name in ("AuthenticatedIdentity", "agentJobReadScope"):
            self.assertIn(f"const {name} = server_contract.{name};", server)
        attribution = function_flow(server, "agentJobAttribution")
        self.assertIn(".read_scope=tryagentJobReadScope(arena,user)", attribution)
        authority = function_flow(contract, "a2aTaskAuthority")
        # The durable scope binds credentials and grants. In-memory tasks
        # additionally distinguish tenant sessions and revoke/regrant cycles.
        self.assertIn("constscope=tryagentJobReadScope(arena,self);", authority)
        self.assertIn(".scope=scope,", authority)
        self.assertNotIn(".username", authority)
        for field in ("tenant_session", "admitted_authorization_revision"):
            self.assertIn("." + field, authority)
        self.assertRegex(authority, r"\.oauth_policy\)\|(\w+)\|\1\.revision")
        scope = function_flow(contract, "agentJobReadScope")
        for field in (
            "credential_principal",
            "user_instance_id",
            "trusted_changefeed_owner",
            "gateway_policy",
            "permissions",
            "roles",
            "row_filter",
            "metadata_json",
        ):
            with self.subTest(field=field):
                self.assertIn("identity." + field, scope)

        adapters = (api / "protocol_adapters.zig").read_text()
        dispatch = function_flow(adapters, "executeA2aRequest")
        # Both buffered JSON and SSE share one fallible assignment. Failure
        # must never fall back to the owner's embedding cache partition.
        assignments = re.findall(r"\.task_authority=([^;]+);", dispatch)
        self.assertEqual(len(assignments), 1)
        identity = re.search(r"if\(authenticated_identity\)\|(\w+)\|", dispatch)
        self.assertIsNotNone(identity)
        self.assertTrue(
            assignments[0].startswith(f"try{identity[1]}.a2aTaskAuthority(")
        )
        self.assertNotRegex(assignments[0], "catch|orelse")
        for call in (".handleJsonRpc(", ".handleJsonRpcStream("):
            self.assertLess(dispatch.index(".task_authority="), dispatch.index(call))

        library = (ROOT.parent / "lib/a2a/src/root.zig").read_text()
        for method, operations in (
            ("handleJsonRpc", ("get", "cancel")),
            ("executeMessage", ("reserve", "save")),
            ("executeMessageStream", ("reserve", "save")),
        ):
            flow = function_flow(library, method)
            for operation in operations:
                with self.subTest(method=method, operation=operation):
                    keys = re.findall(rf"\.{operation}\([^,()]+,([^,()]+),", flow)
                    self.assertTrue(keys)
                    self.assertEqual(set(keys), {"self.task_authority"})

    def test_a2a_buffered_artifacts_recheck_authority_before_release(self):
        api = ROOT / "antfly/src/api"
        route = function_flow((api / "httpx_handler.zig").read_text(), "a2aRoute")
        # A streaming response may have staged hits before a later model
        # call lost its grant. Validate again before exposing any bytes.
        admission = route.index("ManagedReadFence.agent(authenticated_identity)")
        dispatch = route.index(".executeA2aRequest(")
        release = route.index(".response.body(")
        self.assertRegex(route[dispatch:release], r",authenticated_identity,?\);")
        for stage in (route[admission:dispatch], route[dispatch:release]):
            self.assertIn(".checkAgent()catchreturn", stage)
        server = (api / "http_server.zig").read_text()
        check = function_flow(server, "checkAgent")
        self.assertIn("confirmReadRevision(", check)
        self.assertIn(
            "AuthenticatedIdentity.oauthPolicyCurrent(self.oauth_policy)", check
        )
        oauth = function_flow(
            (api / "server_contract.zig").read_text(), "oauthPolicyCurrent"
        )
        for condition in (".expires", ".watch.current(", "binding.current("):
            self.assertIn(condition, oauth)

    def test_ha_key_withdrawal_requires_local_and_remote_apply(self):
        runtime = (ROOT / "antfly/src/standalone/runtime.zig").read_text()
        replay = function_flow(runtime, "applyHotStandbyMetadata")
        restart = function_flow(runtime, "replayHotStandbyCatalogEntry")
        self.assertIn("applyKeyWithdrawalRecord(ptr,record)", replay)
        self.assertIn("applyHotStandbyMetadata(self,record)", restart)
        self.assertIn("manager.auth_mutations = .seeded", runtime)
        handler = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        gate = function_flow(handler, "hotStandbyMutationRejection")
        start = gate.index("mutation.surface==.auth_api_key")
        exception = gate[start : gate.index("returnnull", start)]
        for guard in (
            "ctx.request.method==.DELETE",
            "routes.matchUserApiKey(path)!=null",
            "policy.catalog_create_enabled",
            "policy.remote_apply_mutations_enabled",
            "manager.auth_mutations==.replicated_keys",
        ):
            self.assertIn(guard, exception)
        source = (ROOT / "antfly/src/usermgr/ha_withdrawal.zig").read_text()
        publish = function_flow(source, "publish")
        position = 0
        for operation in (
            "enabled(",
            "acquireShared()",
            "appendHotStandbyCatalogCreate(",
            "applyKeyWithdrawal(",
            "acknowledgeHotStandbyCatalogCreate(",
            "return.applied",
        ):
            position = publish.index(operation, position) + len(operation)

    def test_row_filter_replacement_has_one_durable_commit(self):
        manager = (ROOT / "antfly-embedded/src/usermgr/user_manager.zig").read_text()
        setter = function_flow(manager, "setSubjectRowFilterUnlocked")
        self.assertIn("self.enforcer.setNamedPolicy(", setter)
        self.assertNotIn("removeFilteredNamedPolicy(", setter)
        adapter = (ROOT / "antfly/src/usermgr/storage_adapter.zig").read_text()
        replace = function_flow(adapter, "replacePolicy")
        self.assertEqual(replace.count("txn.commit()"), 1)
        position = 0
        for operation in (
            "txn=tryself.store.beginWrite()",
            "txn.get(casbin_namespace,old)",
            "txn.delete(casbin_namespace,old)",
            "txn.put(casbin_namespace,new,",
            "txn.commit()",
        ):
            position = replace.index(operation, position) + len(operation)
        self.assertIn("rowFilterFields(", function_flow(adapter, "ruleFromKey"))
        contract = (ROOT / "antfly/src/usermgr/portable_seed_contract.zig").read_text()
        self.assertIn("rowFilterFields(", function_flow(contract, "observe"))

    def test_packaged_policy_store_keeps_transactional_cursor_access(self):
        client = (
            ROOT / "antfly/src/storage/kernel_system_store_client.zig"
        ).read_text()
        for access in ("Read", "Write"):
            with self.subTest(access=access):
                wrapper = f"singleNamespace{access}OpenCursor"
                vtable = client.split(
                    f"const single_namespace_{access.lower()}_vtable =", 1
                )[1].split("};", 1)[0]
                self.assertIn(f".open_cursor = {wrapper}", vtable)
                body = function_flow(client, wrapper)
                guard = body.index("tryrequireNamespace(wrapper.expected,namespace)")
                self.assertLess(guard, body.index("wrapper.txn.openCursor()"))

    def test_unconfirmed_row_filters_fence_reads_removal_and_seed_export(self):
        casbin = (ROOT.parent / "lib/casbin/src/mod.zig").read_text()
        for operation in ("getFilteredNamedPolicy", "removeFilteredNamedPolicy"):
            self.assertIn("tryself.requireConfirmed(", function_flow(casbin, operation))
        self.assertIn(
            "self.replacementCommitted(", function_flow(casbin, "setNamedPolicy")
        )
        manager = (ROOT / "antfly-embedded/src/usermgr/user_manager.zig").read_text()
        export = function_flow(manager, "exportPortableSeedWithLease")
        self.assertIn('tryself.enforcer.requireConfirmed("p2",0,&.{})', export)
        handler = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        for endpoint in (
            "deleteUser",
            "listAuthSubjects",
            "listRowFilters",
            "getRowFilter",
            "setRowFilter",
            "removeRowFilter",
            "listSubjectRowFilters",
            "getSubjectRowFilter",
            "setSubjectRowFilter",
            "removeSubjectRowFilter",
        ):
            with self.subTest(endpoint=endpoint):
                self.assertIn(
                    "error.PolicyOutcomeUnknown=>returnrowFilterUnconfirmed(ctx)",
                    function_flow(handler, endpoint),
                )
                if endpoint.startswith(("set", "remove")):
                    self.assertIn(
                        "else=>returnrowFilterWriteFailure(ctx,err)",
                        function_flow(handler, endpoint),
                    )

    def test_auth_management_reads_clone_under_lease_and_free_with_owner(self):
        handler = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        for endpoint, read, cleanup in (
            ("listUsers", "listUsers", "freeOwnedStrings(manager.alloc,users)"),
            (
                "getUserPermissions",
                "getPermissionsForUser",
                "freePermissions(manager.alloc,permissions)",
            ),
            (
                "listUserRoles",
                "getRolesForUser",
                "freeOwnedStrings(manager.alloc,roles)",
            ),
            (
                "listAuthSubjects",
                "listAuthSubjects",
                "freeAuthSubjects(manager.alloc,subjects)",
            ),
            (
                "listRowFilters",
                "listRowFilters",
                "freeRowFilters(manager.alloc,row_filters)",
            ),
            ("getRowFilter", "getRowFilter", "manager.alloc.free(filter_json)"),
            (
                "listSubjectRowFilters",
                "listSubjectRowFilters",
                "freeRowFilters(manager.alloc,row_filters)",
            ),
            (
                "getSubjectRowFilter",
                "getSubjectRowFilter",
                "manager.alloc.free(filter_json)",
            ),
            ("listApiKeys", "listApiKeys", "freeApiKeys(manager.alloc,keys)"),
        ):
            with self.subTest(endpoint=endpoint):
                body = function_flow(handler, endpoint)
                position = 0
                for step in (
                    "copy:{varlease=trymanager.acquireSnapshotLease();",
                    "deferlease.release();break:copy",
                    f"manager.{read}(",
                    ";};",
                    cleanup,
                    "ctx.openApiJson(",
                ):
                    position = body.index(step, position) + len(step)
        for endpoint in ("createUser", "createApiKey"):
            with self.subTest(endpoint=endpoint):
                self.assertIn(
                    "defercreated.deinit(manager.alloc);",
                    function_flow(handler, endpoint),
                )

    def test_ha_absent_key_retries_require_standby_confirmation(self):
        manager = (ROOT / "antfly-embedded/src/usermgr/user_manager.zig").read_text()
        delete = function_flow(
            manager[manager.index("pub const UserManager = struct") :], "deleteApiKey"
        )
        self.assertIn("publisher.confirm_absent(publisher.ptr)", delete)
        self.assertIn(".uncertain=>error.KeyWithdrawalOutcomeUnknown", delete)
        source = (ROOT / "antfly/src/usermgr/ha_withdrawal.zig").read_text()
        policy = function_flow(source, "enabled")
        self.assertIn("validateSyncPolicyNames(policy.standby_names)", policy)
        confirm = function_flow(source, "confirmAbsent")
        self.assertNotIn("appendHotStandbyCatalogCreate", confirm)
        self.assertLess(
            confirm.index(
                "acknowledgeHotStandbyExistingCatalog()catchreturn.uncertain"
            ),
            confirm.index("return.applied"),
        )

    def test_auth_directory_mounts_cover_direct_kernel_and_standby_opens(self):
        root = ROOT / "antfly/src"
        for server in ("standalone", "metadata", "data"):
            with self.subTest(server=server):
                source = (root / server / "runtime.zig").read_text()
                self.assertIn("auth_protection = try AuthProtection.init(", source)
                self.assertIn(
                    "BackendHandle.open(alloc, resolved.auth_store_root_dir, .{ .directory_key = auth_protection.key() })",
                    source,
                )
                self.assertNotIn(
                    "BackendHandle.open(alloc, resolved.auth_store_root_dir, .{})",
                    source,
                )
        kernel = function_flow(
            (root / "capi/server_owner.zig").read_text(), "createStorageOwnerContext"
        )
        self.assertIn(".directory_key=context.auth_protection.key()", kernel)
        contract = (root / "usermgr/portable_seed_contract.zig").read_text()
        self.assertIn("self.installWithKeyring(", function_flow(contract, "install"))
        self.assertIn(
            ".directory_key=protection.key()",
            function_flow(contract, "installWithKeyring"),
        )

    def test_standby_and_direct_restore_install_the_checked_auth_seed(self):
        root = ROOT / "antfly/src"
        standby = root / "storage/hot_standby"
        adapter = (root / "usermgr/storage_adapter.zig").read_text()
        direct = function_flow(adapter, "materializePortableSeedToPath")
        live = function_flow(
            (standby / "seed_materialization.zig").read_text(), "materialize"
        )
        for flow, admission, target in (
            (
                direct,
                "portable_seed_contract.parse(alloc,expected_generation,artifact_json)",
                "target_root",
            ),
            (
                live,
                "seed_topology.parseAuthArtifact(alloc,request.generation,artifact,artifact_json)",
                "auth_root",
            ),
        ):
            with self.subTest(target=target):
                check = flow.index(admission)
                self.assertIn(
                    f"seed.install(alloc,lsm_backend.BackendHandle,{target})",
                    flow[check:],
                )
                self.assertNotIn("beginBatch(", flow)
        topology = (standby / "seed_topology.zig").read_text()
        self.assertIn(
            "parseAuthWithKeyring(alloc,generation,artifact,body,authKeyring())",
            function_flow(topology, "parseAuthArtifact"),
        )
        capture = function_flow(
            (root / "data/runtime.zig").read_text(),
            "prepareDefaultHotStandbySeedSnapshot",
        )
        self.assertIn("ring=topology.authKeyring()", capture)
        self.assertIn("relative=topology.authPath(ring)", capture)
        self.assertIn(
            "topology.writeAuthFile(alloc,io,auth_path,ring,request.generation,auth_json)",
            capture,
        )
        self.assertNotIn("writeStreamingAll(io,auth_json)", capture)
        bound = function_flow(topology, "parseAuthWithKeyring")
        self.assertLess(
            bound.index("Sha256.hash(body,"), bound.index("openAuthArtifact(")
        )
        opening = function_flow(topology, "openAuthArtifact")
        self.assertNotIn("alloc.alloc(", opening)
        self.assertIn("errdeferstd.crypto.secureZero(u8,clear[0..pos])", opening)
        self.assertLess(
            opening.index("pos+frame.len>input.seek"), opening.index("@memcpy(")
        )
        self.assertLess(
            bound.index("openAuthArtifact("), bound.index("auth_seed.parse(")
        )
        self.assertLess(
            bound.index("Sha256.hash(body,"), bound.index("auth_seed.parse(")
        )
        contract = (root / "usermgr/portable_seed_contract.zig").read_text()
        self.assertIn(
            "validateEntries(alloc,parsed.value.entries)",
            function_flow(contract, "parse"),
        )
        capture = function_flow(adapter, "exportPortableSeedFromStores")
        self.assertIn("serializeSeed(alloc,generation,entries.items)", capture)
        serialization = function_flow(adapter, "serializeSeed")
        self.assertIn("std.Io.Writer.fixed(result)", serialization)
        self.assertIn("std.crypto.secureZero(u8,result)", serialization)
        self.assertLess(
            capture.index("identities.observe("), capture.index("identities.finish()")
        )

    def test_standby_retirement_and_install_share_credential_validation(self):
        root = ROOT / "antfly/src"
        embedded = ROOT / "antfly-embedded/src"
        contract = (root / "usermgr/portable_seed_contract.zig").read_text()
        for function in ("validateStream", "validateEntries"):
            flow = function_flow(contract, function)
            self.assertLess(
                flow.index("validateEntry(&identities,"),
                flow.index("identities.finish()"),
            )
        cli = function_flow((root / "cmd/storage.zig").read_text(), "runLocalStorage")
        self.assertIn(
            'verifyAuthSeed(@import("../usermgr/portable_seed_contract.zig").validateStream,',
            cli,
        )
        files = (embedded / "common/backup_files.zig").read_text()
        audit = function_flow(files, "verifyAuthSeed")
        self.assertLess(
            audit.index("verifyStream("), audit.index(".credentials_validated=true")
        )
        self.assertIn(
            "codec.verifyScopedPayload(", function_flow(files, "verifyStream")
        )
        codec = (embedded / "storage/encrypted_backup.zig").read_text()
        verify = function_flow(codec, "verifyPayload")
        self.assertLess(
            verify.index("validate(alloc,"), verify.index("tryself.nextFrame()")
        )
        self.assertLess(
            verify.index("tryself.nextFrame()"),
            verify.index("returnself.completedVerification(alloc);"),
        )
        opener = codec.split("pub const Opener = struct {", 1)[1]
        gate = function_flow(opener, "completedDependency")
        self.assertLess(
            gate.index(
                "if(!self.frame.endedorself.failure!=null)returnerror.InvalidEncryptedBackup;"
            ),
            gate.index("returnself.header.registration.value;"),
        )
        finish = function_flow(opener, "completedVerification")
        self.assertLess(
            finish.index("tryself.completedDependency()"),
            finish.index("Verification.fromVerified("),
        )

    def test_auth_directory_validates_credentials_before_publish_and_receipt(self):
        source = (ROOT / "antfly/src/storage/auth_directory.zig").read_text()
        migration = function_flow(source, "migrate")
        self.assertLess(
            migration.index("verifyRecordsObserved("), migration.index("audit.finish()")
        )
        self.assertLess(
            migration.index("audit.finish()"), migration.index("stage.publishNew()")
        )
        reopen = function_flow(source, "verify")
        for name in ("users_namespace", "casbin_namespace"):
            self.assertLess(
                reopen.index(f"audit.scan(a,&backend,contract.{name})"),
                reopen.index("audit.finish()"),
            )
        self.assertLess(
            reopen.index("audit.finish()"), reopen.index("inventory.appendInventory(")
        )
        self.assertIn("self.identities.observe(", function_flow(source, "observe"))
        self.assertIn("self.identities.finish()", function_flow(source, "finish"))

    def test_derived_release_translates_errors_across_compiled_libraries(self):
        # The API and execution libraries can assign different numeric IDs
        # to error.Forbidden even when a single-module unit test passes.
        source = (ROOT / "antfly-embedded/src/storage/db/types.zig").read_text()
        start = source.index("pub const DerivedRelease = struct")
        bridge = source[start : source.index("\n    };", start)]
        fields = "".join(token.value for token in tokens(bridge))
        self.assertIn("check:*constfn(*anyopaque)callconv(.c)errors.Status", fields)
        self.assertIn("errors.statusFromError(err)", function_flow(bridge, "run"))
        self.assertIn(
            "errors.errorFromStatus(status)", function_flow(bridge, "revalidate")
        )

    def test_managed_document_grants_use_scoped_roles_and_erasing_scratch(self):
        manager = (ROOT / "antfly-embedded/src/usermgr/user_manager.zig").read_text()
        sign = function_flow(manager, "signRowPolicyRolesImpl")
        admission = sign.index("sortedRoleDigest(admitted_roles)")
        scope = sign.index("containsManagedRole(requested,role)", admission)
        self.assertIn(".roles=role_views[0..role_count]", sign[scope:])

        api = ROOT / "antfly/src/api"
        ops = (api / "managed_point_operations.zig").read_text()
        self.assertIn(".erase_on_free=true", function_flow(ops, "sensitiveScratch"))
        for name, kind in (("execute", "Request"), ("executeWrite", "WriteRequest")):
            flow = function_flow(ops, name)
            self.assertIn("scratch=sensitiveScratch(a)", flow)
            self.assertIn(f"parseFromSlice({kind},scratch.allocator(),body,", flow)
            self.assertIn("deferrequest.deinit()", flow)
        client = (api / "managed_point_client.zig").read_text()
        exchange = function_flow(client, "exchange")
        self.assertIn("constcontext=tryadmission.bind(caller)", exchange)
        self.assertIn(
            "self.probeVoters(a,route,request,caller,context,is_write)", exchange
        )
        probe = function_flow(client, "probeVoters")
        scratch = probe.index("scratch=ops.sensitiveScratch(a)")
        encode = probe.index("valueAlloc(scratch.allocator(),outgoing,", scratch)
        self.assertIn("deferscratch.allocator().free(body)", probe[encode:])
        for privacy in (
            "outgoing.lookup.include_data_urls=false",
            "outgoing.lookup.include_grant_authority=false",
            "outgoing.lookup.sql_principal=null",
        ):
            self.assertIn(privacy, probe[:encode])

    def test_managed_lookup_filter_grammar_precedes_delivery_and_owner_admission(self):
        embedded = ROOT / "antfly-embedded/src"
        cli = function_flow(
            (ROOT / "antfly/src/cmd/cli/query.zig").read_text(), "lookup"
        )
        self.assertLess(
            cli.index("contract.validateFilter("), cli.index("client.lookupKey(")
        )
        self.assertIn(".filter_query=options.filter_query", cli)
        client = function_flow(
            (ROOT / "antfly-client/src/client.zig").read_text(), "lookupKey"
        )
        self.assertIn(".filter_query=params.filter_query", client)
        self.assertIn("self.inner.lookupKey(table_name,key,params)", client)
        handler = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        self.assertIn(
            "contract.validateFilter(", function_flow(handler, "decodeManagedFilter")
        )
        binding = (embedded / "storage/lite/protected_document_filter.zig").read_text()
        self.assertIn("wire.parseFilter(", function_flow(binding, "validate"))
        syntax = (embedded / "api/managed_document.zig").read_text()
        self.assertIn("parseFilter(", function_flow(syntax, "validateFilter"))
        self.assertNotIn("storage/", syntax)
        self.assertNotIn("usermgr/", syntax)

    def test_managed_projection_restricts_decryption_at_the_owner(self):
        api = ROOT / "antfly/src/api"
        handler = function_flow(
            (api / "httpx_handler.zig").read_text(), "lookupManagedDocument"
        )
        self.assertIn("decrypt,options.opts.fields,", handler)
        server = (api / "http_server.zig").read_text()
        sign = function_flow(server, "signManagedDocumentPointGrant")
        self.assertIn(".document_projection=if(access==.read)projectionelse&.{}", sign)
        self.assertIn(".decrypt_roles=if(decrypt)authority.decrypt_roleselse&.{}", sign)
        self.assertIn(".document_filter_json=filter_json", sign)
        replica = (ROOT / "antfly/src/data/managed_replica.zig").read_text()
        direct = function_flow(replica, "readRow")
        self.assertIn(
            "owner.getProjectedVersionedControlled(a,token,key,decrypt,&version,context)",
            direct,
        )
        self.assertIn("owner.getControlled(a,token,key,decrypt,context)", direct)
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        point = function_flow(runtime, "readManagedPointWithIssuer")
        self.assertLess(
            point.index("budget.bind(context)"), point.index("ranges.readPointRow(")
        )
        self.assertIn("request.lookup.require_serving,&bounded)", point)
        self.assertIn(
            "self.waitRead(a,pending,grant,key,decrypt,context)",
            function_flow(runtime, "readPointRow"),
        )
        waiting = function_flow(runtime, "waitRead")
        self.assertIn("self.waitQualifiedRead(pending,key,context)", waiting)
        self.assertIn("deferself.releaseQualifiedRead(retained)", waiting)
        self.assertIn(
            "retained.file.readRowControlled(a,grant,key,decrypt,pending.versioned,context)",
            waiting,
        )
        embedded = ROOT / "antfly-embedded/src"
        authority = (embedded / "usermgr/row_policy_authority.zig").read_text()
        for name in ("sign", "requireScope"):
            self.assertIn("validManagedProjection(", function_flow(authority, name))
        documents = (embedded / "storage/lite/protected_documents.zig").read_text()
        for entry in (
            "getControlled",
            "getVersioned",
            "getProjectedVersionedControlled",
        ):
            self.assertIn("self.readPoint(", function_flow(documents, entry))
        projected = function_flow(documents, "readPoint")
        self.assertIn("projected=options.reply==.projected", projected)
        self.assertIn(
            "s.admitVerified(token,.read,options.decrypt,projected)", projected
        )
        self.assertIn("verified.proof.value.document_projection", projected)
        predicate = projected.index("verified.proof.value.document_filter_json")
        self.assertIn(
            "document_filter.Plan.bind(memory.allocator(),json,s.config.policy)",
            projected[predicate : projected.index("returnreadDocument(")],
        )
        self.assertIn(".erase_on_free=true", projected)
        self.assertIn(".limit=s.config.document_limits.memory_bytes", projected)
        binding = (embedded / "storage/lite/protected_document_filter.zig").read_text()
        classify = "definition.classifyPath("
        self.assertIn(classify, function_flow(binding, "validate"))
        self.assertIn(classify, documents)
        admit = function_flow(documents, "admitVerified")
        roles = admit.index("fields.count()==0")
        narrow = admit.index("!user.selectsDocumentPath(path)", roles)
        self.assertIn(
            "fields.unset(i)", admit[narrow : admit.index(".decrypted_fields=fields")]
        )
        preflight = function_flow(documents, "admitEnvelopes")
        self.assertIn("s.plainSize(", preflight)
        self.assertIn("bytes+field_overhead", preflight)
        self.assertIn("required>memory.limit-|memory.live", preflight)
        self.assertIn("s.config.document_limits.decryption_bytes", preflight)
        self.assertNotIn("s.readKey(", preflight)
        reveal = function_flow(documents, "revealDocument")
        self.assertLess(
            reveal.index("tryadmitEnvelopes("), reveal.index("s.readKey(grant)")
        )
        self.assertLess(
            reveal.index("size>memory.limit-|memory.live"),
            reveal.index("memory.backing.alloc("),
        )
        self.assertIn("errdeferoutput.deinit(memory.backing)", reveal)
        self.assertLess(
            reveal.index("grant.decrypted_fields.isSet(i)"),
            reveal.index("s.readKey(grant)"),
        )
        self.assertIn(
            "context.ensureActive()",
            reveal[reveal.index("s.readKey(grant)") : reveal.index("s.unsealWithKey(")],
        )
        view = reveal.index("query.projectLookupView(")
        self.assertIn(".fields=fields", reveal[view : reveal.index("std.fmt.count(")])
        self.assertIn("grant.check(s)", reveal[view : reveal.index("returnoutput;")])
        read = function_flow(documents, "readDocument")
        miss = read.index("orelsereturnnull;")
        self.assertIn(
            ".credential_filter_json=if(plan.filter)|predicate|predicate.json",
            read[:miss],
        )
        self.assertIn(
            "projection.bind(plan.fields,s.config.policy.paths())", read[:miss]
        )
        self.assertIn(".fields=source,.include_all_fields=source.len==0", read[:miss])
        self.assertLess(miss, read.index("revealDocument("))
        self.assertIn("s.lookupGranted(a,plan.grant,row,", read)
        self.assertIn(
            "s.lookupGranted(a,grant,row,", function_flow(documents, "lookupRow")
        )
        lookup = function_flow(documents, "lookupGranted")
        fetch = lookup.index("self.connection.db.lookup(")
        self.assertIn("opts.execution_deadline_ns=context.deadline_ns", lookup[:fetch])
        self.assertIn("opts.execution_io=context.deadline_io", lookup[:fetch])
        self.assertIn("opts.cancellation=if(context.cancellation.ptr", lookup[:fetch])
        self.assertIn(
            "trygrant.check(self)", lookup[fetch : lookup.index("returnresult;")]
        )

    def test_lite_sql_binds_grants_and_erases_decrypted_pages(self):
        lite = ROOT / "antfly-embedded/src/storage/lite"
        documents = (lite / "protected_documents.zig").read_text()
        public = function_flow(documents, "queryPublic")
        self.assertIn("token,false,sql,parameters", public)
        adapter = (lite / "protected_column_sql.zig").read_text()
        query = function_flow(adapter, "execute")
        run = query.index("runtime.execute(")
        self.assertIn("state.admit(token,.read,decrypt)", query[:run])
        self.assertIn("policy.execution(preparation.live)", query[:run])
        self.assertIn(
            "compiled.statement.explain.statementelse&compiled.statement", query[:run]
        )
        self.assertIn("inner.*!=.selectorinner.requiresWriteAdmission()", query[:run])
        self.assertIn("compiled.uses_row_locks", query[:run])
        self.assertIn(
            "self.result_rows>runtime.Limits.max_result_rows",
            function_flow(adapter, "validate"),
        )
        self.assertIn(".work=limits.managed_read", query[:run])
        workspace = function_flow(adapter, "execution")
        self.assertIn(".spill_bytes=0", workspace)
        self.assertIn("if(self.encrypted_spill)", workspace)
        self.assertIn("limits.spill_root=spill.directory", workspace)
        self.assertIn("limits.spill_bytes=spill.max_bytes", workspace)
        self.assertIn(
            "self.work.constrain(req.managed_budget)", function_flow(adapter, "open")
        )
        self.assertIn("grant.check(state)", query[run : query.index("returnresult;")])
        reveal = function_flow(documents, "revealSqlPage")
        decrypt = reveal.index("self.unsealWithKey(")
        point = function_flow(documents, "lookupRow")
        self.assertLess(
            point.index("trys.readKey(grant)"), point.index("tryrevealPrivate(")
        )
        key = reveal.index("tryself.readKey(grant)")
        self.assertLess(key, decrypt)
        self.assertIn("selected.subsetOf(grant.decrypted_fields)", reveal[:key])
        resolve = function_flow(documents, "readKey")
        self.assertIn(
            "trygrant.check(self)",
            resolve[resolve.index("tryself.secret()") : resolve.index("returnkey;")],
        )
        ranges = function_flow(
            documents[documents.index("pub const RangeCursor = opaque") :], "next"
        )
        self.assertLess(
            ranges.index("trys.readKey(grant)"), ranges.index("tryrevealPrivate(")
        )
        self.assertIn("secureZero(", reveal[:decrypt])
        self.assertIn("grant.check(self)", reveal[decrypt:])
        self.assertIn("returnpull(raw,a,limit,null)", function_flow(adapter, "next"))
        self.assertIn(
            "returnpull(raw,a,limit,probe)", function_flow(adapter, "nextManagedProbe")
        )
        delivery = function_flow(adapter, "pull")
        self.assertIn("errdeferpage.deinit()", delivery)
        self.assertIn(
            "trycheckpoint(c.source)",
            delivery[delivery.index("errdeferpage.deinit()") :],
        )
        bound = function_flow(adapter, "reveal")
        self.assertLess(
            bound.index("trycheckpoint(c.source)"), bound.index("revealSqlPage(")
        )
        for name in ("scanPage", "hydratePage"):
            page = function_flow(adapter, name)
            self.assertLess(
                page.index("c.meter.accountNative("), page.index("c.reveal(")
            )
            self.assertIn(".sensitive_bytes=secrets", page[page.index("c.reveal(") :])

    def test_embedded_protected_sql_reuses_one_cut_for_selection_and_hydration(self):
        storage = ROOT / "antfly-embedded/src/storage"
        adapter = (storage / "lite/protected_column_sql.zig").read_text()
        self.assertIn(
            ".supports_expression_access_hints=true", function_flow(adapter, "backend")
        )
        backend = function_flow(adapter, "backend")
        self.assertIn(".supports_scan_order=true", backend)
        self.assertIn(".open_statement=openStatement", backend)
        self.assertIn(
            "tryopen(raw,a,entry.table,entry.request)",
            function_flow(adapter, "openStatement"),
        )
        opening = function_flow(adapter, "open")
        self.assertIn("RangeOptions.validPublicKeys(bounds.alternatives)", opening)
        self.assertIn(".auto_index=!hydrate", opening)
        self.assertEqual(opening.count("openRelationalReadSessionAtSnapshot("), 2)
        self.assertIn(",opts,self.cut)", opening)
        self.assertIn(",scoring,self.cut)", opening)
        self.assertIn("scoring.fields=&.{order.column}", opening)
        self.assertIn(".remaining=&self.work", opening)
        scoring = function_flow(adapter, "scorePage")
        self.assertIn("selection.observeRow(", scoring)
        self.assertIn("c.meter.accountNative(", scoring)
        self.assertNotIn(".reveal(", scoring)
        hydrate = function_flow(adapter, "hydratePage")
        self.assertLess(
            hydrate.index("c.session.lookupSqlBatch("),
            hydrate.index("s.requireVersion("),
        )
        self.assertLess(hydrate.index("s.requireVersion("), hydrate.index("c.reveal("))
        for path in (scoring, function_flow(adapter, "scanPage")):
            self.assertIn(".resolve_primary_end=true", path)
        self.assertIn(".records_examined=@intCast(batch.primary_lookups)", hydrate)
        self.assertIn(".primary_lookups=@intCast(batch.primary_lookups)", hydrate)
        self.assertIn("c.position+=batch.consumed", hydrate)
        physical = function_flow(
            (storage / "db/relational/rows/rows.zig").read_text(), "lookupBatchFormat"
        )
        self.assertLess(
            physical.index("budget.records-attempted"),
            physical.index("attempted+=requested"),
        )
        self.assertLess(
            physical.index("attempted+=requested"),
            physical.index("scope.getManySorted("),
        )
        self.assertIn(".primary_lookups=attempted", physical)
        for path in (scoring, hydrate):
            self.assertNotIn("openRelationalReadSession", path)
            self.assertIn("c.meter.remaining.nextRecords()", path)
        native = function_flow(
            (storage / "db/relational/rows/read_session.zig").read_text(),
            "lookupSqlBatch",
        )
        lookup = native.index("session.reader.lookupSqlBatch(")
        self.assertIn("session.normalization_only", native[:lookup])
        self.assertIn("trysession.checkpoint()", native[:lookup])
        self.assertIn("trysession.checkpoint()", native[lookup:])

    def test_named_sql_requires_opt_in_and_revalidates_before_delivery(self):
        api = (ROOT / "antfly-embedded/src/capi/protected_api.zig").read_text()
        public = function_flow(api, "antfly_db_protected_select_json")
        private = function_flow(api, "antfly_db_protected_select_decrypted_json")
        self.assertIn("parameters.bytes(),false,out},select)", public)
        self.assertIn("parameters.bytes(),true,out},select)", private)
        query = function_flow(api, "select")
        self.assertIn("if(decrypt)t.relational.queryProtected(", query)
        encode = query.index("trystd.heap.c_allocator.alloc(u8,size)")
        self.assertIn("if(size>memory-|budget.live)", query[:encode])
        self.assertIn(".erase_on_free=true", query[:encode])
        release = query.index("out.*=encoded;")
        self.assertIn(
            "errdeferapi.antfly_buffer_free_zero(&encoded)", query[encode:release]
        )
        self.assertIn(
            "if(decrypt)tryt.relational.confirmProtectedRead(proof)",
            query[encode:release],
        )
        self.assertIn(
            "elsetryt.relational.confirmPublicRead(proof)", query[encode:release]
        )

    def test_managed_column_selection_is_bound_before_point_and_range_reads(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        cut = function_flow(server, "signManagedSqlCut")
        self.assertIn(
            ".sql_projection=if(selection.decrypt==.selected)selection.decrypt.selected.mask",
            cut,
        )
        embedded = ROOT / "antfly-embedded/src"
        manager = (embedded / "usermgr/user_manager.zig").read_text()
        self.assertIn(
            ".sql_projection=managed.sql_projection",
            function_flow(manager, "signManagedSqlGrant"),
        )
        documents = (embedded / "storage/lite/protected_documents.zig").read_text()
        admit = function_flow(documents, "admitVerified")
        mask = admit.index("user.sql_projection)|mask|")
        check = admit.index("!selected.subsetOf(fields)", mask)
        self.assertIn(
            "fields=selected", admit[check : admit.index(".decrypted_fields=fields")]
        )
        point = function_flow(documents, "lookupRow")
        self.assertIn("projectedFields(s,null,grant.decrypted_fields,", point)
        self.assertIn("revealPrivate(s,a,grant.decrypted_fields,", point)
        self.assertIn(
            "!selected.subsetOf(grant.decrypted_fields)",
            function_flow(documents, "openRange"),
        )
        cursor = documents[documents.index("pub const RangeCursor =") :]
        self.assertIn(
            "!c.selected.subsetOf(grant.decrypted_fields)",
            function_flow(cursor, "next"),
        )

    def test_managed_sql_binds_expression_protection_before_optimizer_access(self):
        sql = ROOT / "antfly-embedded/src/sql"
        source = (sql / "relation_binding.zig").read_text()
        inputs = source.split("const Inputs = struct", 1)[1]
        protection = source.split("pub const ProjectionProtection = struct", 1)[1]
        # Adding a scalar, predicate or operator requires an explicit
        # dependency decision. Keep these switches exhaustive.
        for body, name in (
            (inputs, "expression"),
            (inputs, "predicate"),
            (source, "nodeWithRows"),
        ):
            flow = function_flow(body, name)
            self.assertIn("switch(", flow, name)
            self.assertNotIn("else=>", flow, name)

        # Liveness and protection must use the same resolved input visitor.
        for body, name in ((source, "markSelect"), (protection, "resolveDomain")):
            flow = function_flow(body, name)
            self.assertIn(":Inputs=", flow, name)
            for operation in ("projection", "selection", "order", "window"):
                self.assertIn(f".{operation}(", flow, name)
        self.assertIn("resolveDomain(", function_flow(protection, "direct"))
        self.assertIn("resolveDomain(", function_flow(protection, "resolve"))
        self.assertIn(
            "table.isManagedPrivateColumn(", function_flow(source, "relation")
        )
        self.assertIn(
            "column.private_sources", function_flow(source, "wildcardMatches")
        )

        describe = (sql / "describe.zig").read_text()
        self.assertIn(
            "ProjectionProtection.direct(",
            function_flow(describe, "bindWithQueryShape"),
        )
        self.assertIn(
            "projectionProtection()",
            function_flow(describe, "projectsManagedPlaintext"),
        )
        runtime = (sql / "relation_runtime.zig").read_text()
        lineage = function_flow(runtime, "publicLineage")
        for dependency in ("private_sources", "private_rows", "isManagedPrivateColumn"):
            self.assertIn(dependency, lineage)
        for operation in ("publicJoinColumn", "columnStatistics", "sampleReduction"):
            self.assertIn(".publicLineage(", function_flow(runtime, operation))

    def test_managed_sql_authorizes_each_resolved_alias_before_execution(self):
        sql = ROOT / "antfly-embedded/src/sql"
        catalog = (sql / "catalog.zig").read_text()
        managed = function_flow(catalog, "authorizeManagedRead")
        callback = managed.index("owner.authorize(")
        for token in (
            "selected&~table.managed_read_grants",
            "admitted.managed_read_grants=0;",
            "admitted.managed_read_pending=false;",
            "admitted.managed_read_selection=null;",
        ):
            self.assertLess(managed.index(token), callback)
        self.assertLess(callback, managed.index("table.*=admitted;"))

        binder = (sql / "relation_binding.zig").read_text()
        self.assertIn(
            "self.managed_references.put(", function_flow(binder, "referenceColumn")
        )
        keys = function_flow(binder, "keyJoin")
        self.assertIn("self.referenceColumn(l)", keys)
        self.assertIn("self.referenceColumn(r)", keys)
        physical = function_flow(binder, "projectScans")
        self.assertIn("builder.managed_references.get(", physical)
        self.assertIn("==.requested", physical)
        lookup = function_flow(binder, "checkedField")
        self.assertLess(
            lookup.index("returnerror.Forbidden"),
            lookup.index("returnerror.AmbiguousSqlColumn"),
        )
        self.assertIn("request.table.selectManagedRead(", physical)
        projection = binder.split("pub const ProjectionProtection = struct", 1)[1]
        self.assertIn("table.selectManagedRead(", function_flow(projection, "direct"))
        distinct = (sql / "distinct_lowering.zig").read_text()
        self.assertIn(".lookupInput(", function_flow(distinct, "column"))
        self.assertIn("checkedField(", function_flow(binder, "lookupInput"))
        describe = (sql / "describe.zig").read_text()
        self.assertIn(
            ".pending_references=null;",
            function_flow(describe, "authorizeManagedReads"),
        )
        owner = (ROOT / "antfly/src/api/sql/execution/managed_relation.zig").read_text()
        for entry in ("configureRead", "configureMaterializedRead"):
            self.assertIn(".requiresStructuredRead(", function_flow(owner, entry))
        # Resolving a second schema through the search path can select a
        # different physical table from the pinned statement. Only the binder
        # owns the equality witness and the set of requested inputs.
        for obsolete in (
            "managed_natural_probe",
            "grantProbe(",
            "selectNaturalKeys(",
            "selectJoinKeys(",
            "JoinOperand",
        ):
            self.assertNotIn(obsolete, owner)
        self.assertIn(".requires_join_equality=discovery", function_flow(owner, "bind"))
        bound_join = function_flow(binder, "relation")
        self.assertIn("self.requiresJoinEquality(first_scan)", bound_join)
        self.assertIn(
            "!pairedEquality(expression_,left.columns,right.columns)", bound_join
        )
        self.assertIn("authorizeManagedReads(", function_flow(describe, "bindInternal"))
        # A standalone star and COPY without a column list both use an
        # empty AST projection. Neither may expose the discovery schema.
        self.assertIn(".isManagedPrivateColumn(", function_flow(describe, "copyRead"))
        direct = function_flow(describe, "bindTableStatement")
        self.assertIn("table.managed_read_pending", direct)
        self.assertIn("bindRelationSelect(", direct)
        for path, function in (
            ("runtime.zig", "admitBinding"),
            ("execution_prepare.zig", "bound"),
        ):
            self.assertIn(
                "requireManagedAdmission(",
                function_flow((sql / path).read_text(), function),
            )

    def test_managed_sql_filters_use_the_same_policy_before_routing(self):
        embedded = ROOT / "antfly-embedded/src/sql"
        policy = function_flow(
            (embedded / "catalog.zig").read_text(), "isManagedPrivateColumn"
        )
        for field in ("managed_private_columns", "managed_private_projections"):
            self.assertIn("self." + field, policy)
        predicates = function_flow(
            (embedded / "runtime.zig").read_text(), "bindConditions"
        )
        for tag in ("comparison", "is_null"):
            branch = predicates.split("." + tag + "=>", 1)[1].split("=>", 1)[0]
            self.assertIn("table_def.isManagedPrivateColumn(column)", branch)
        direct = function_flow(
            (embedded / "index_access.zig").read_text(), "directColumn"
        )
        self.assertIn(
            "if(self.table.isManagedPrivateColumn(column))returnnull;", direct
        )
        owner = (ROOT / "antfly/src/api/sql/execution/managed_relation.zig").read_text()
        for name, export in (("open", "bound.*="), ("captureRange", "slot.*=")):
            body = function_flow(owner, name)
            self.assertLess(
                body.index(
                    "if(entry.table.isManagedPrivateColumn(column))returnerror.Forbidden;"
                ),
                body.index(export),
            )

    def test_managed_sql_checks_the_whole_private_projection_before_copying(self):
        source = (
            ROOT / "antfly/src/api/sql/execution/managed_relation.zig"
        ).read_text()
        scalar_inputs = source[source.index("const ScalarInputs = struct") :]
        visit = function_flow(scalar_inputs, "visit")
        row = visit.index("if(rowFunction(call.name))")
        scalar = function_flow(scalar_inputs, "scalarCall")
        self.assertIn(
            "validateFunctionArity(function,call.args.len)catchreturnfalse;", scalar
        )
        guard = "if(!scalarCall(call,function))returnerror.Forbidden;"
        arity = visit.index(guard, row)
        self.assertIn(
            "constaggregate_args=allow_aggregateand!local.sql_scalar.takesKeyMaterial(function);",
            visit[arity : visit.index("if(!allow_aggregate)", arity)],
        )
        self.assertIn(
            "for(call.args)|arg|tryvisit(inputs,arg,aggregate_args,depth-1);",
            visit[arity : visit.index("if(!allow_aggregate)", arity)],
        )
        aggregate = visit[visit.index("if(!allow_aggregate)", arity) :]
        self.assertIn(
            "for(call.args)|arg|tryvisit(inputs,arg,false,depth-1);", aggregate
        )
        self.assertIn(
            "if(call.filter)|filter|tryvisit(inputs,filter,false,depth-1);", aggregate
        )
        # Volatile encryption is an output boundary, never a row function.
        # Check effect eligibility here. The SQL binder collects references
        # from every operand before projection pruning.
        output = function_flow(scalar_inputs, "visitOutput")
        self.assertIn(
            "outputCipher(expr)orelsereturnvisitProjection(inputs,expr)", output
        )
        self.assertLess(output.index(guard), output.index("for(call.args)"))
        self.assertIn("for(call.args)|arg|tryvisit(inputs,arg,false,31);", output)
        assignment = function_flow(source, "constantAssignment")
        self.assertIn("if(depth==0)returnfalse;", assignment)
        checked_call = assignment.index(
            "if(!ScalarInputs.scalarCall(call,function))returnfalse;"
        )
        self.assertIn(
            "for(call.args)|arg|if(!constantAssignment(arg,depth-1))returnfalse;",
            assignment[checked_call:],
        )
        self.assertNotIn("outputCipher(", assignment)
        self.assertIn(
            "ScalarInputs.visitOutput(inputs,expr)",
            function_flow(source, "directOutput"),
        )
        self.assertIn("!outeror!directOutput(", function_flow(source, "readFrame"))
        self.assertNotIn("ScalarInputs.", function_flow(source, "bind"))
        self.assertNotIn("outputCipher(", visit)
        materialize = function_flow(source, "materializeRow")
        decoded = materialize.index("decodeSubset(bytes,private_names,cells)")
        checked = materialize.index(
            "(cell!=null)!=self.selected.isSet(ordinal)", decoded
        )
        copied = materialize.index("a.dupe(u8,private_cells[")
        self.assertLess(checked, copied)
        self.assertIn("copies.appendAssumeCapacity(copy);", materialize[copied:])

    def test_managed_pgp_encryption_is_final_output_only(self):
        source = (
            ROOT / "antfly/src/api/sql/execution/managed_relation.zig"
        ).read_text()
        scalar = (ROOT / "antfly-embedded/src/sql/scalar.zig").read_text()
        # A new packet writer needs an explicit decision about replay and
        # disclosure. Compare the SQL signatures with the managed allowlist.
        writers = {
            "pgp_sym_encrypt",
            "pgp_sym_encrypt_bytea",
            "pgp_pub_encrypt",
            "pgp_pub_encrypt_bytea",
        }
        signatures = function_flow(scalar, "pgpSignature")
        self.assertEqual(
            {
                name
                for name, fields in re.findall(r"\.(\w+)=>\.\{([^{}]+)\}", signatures)
                if ".encrypting=true" in fields
            },
            writers,
        )
        cipher = function_flow(source, "outputCipher")
        [allowlist] = re.findall(r"inlinefor\(\.\{([^{}]+)\}\)", cipher)
        self.assertCountEqual(re.findall(r"\.(\w+)", allowlist), writers)
        self.assertIn(
            "if(std.mem.eql(u8,expr.call.name,@tagName(function)))returnfunction;",
            cipher,
        )
        row_map = source[
            source.index("const row_functions =") : source.index("fn rowFunction(")
        ]
        self.assertTrue(writers.isdisjoint(t.value for t in tokens(row_map)))
        self.assertCountEqual(
            list(operations(source, {"visitOutput"})),
            [("directOutput", "visitOutput")],
        )
        self.assertIn(
            "for(call.args)|arg|tryvisit(inputs,arg,false,31);",
            function_flow(source, "visitOutput"),
        )
        admission = function_flow(source, "configureRead")
        self.assertIn("if(!directRead(statement,&work))returnfalse;", admission)
        self.assertIn(".source=select.source", admission)
        for reader, next_call in (
            ("configurePlaintextRead", "configureRead("),
            ("configureMaterializedRead", "configurePlaintextRead("),
        ):
            self.assertIn(next_call, function_flow(source, reader))
        direct = function_flow(source, "directRead")
        self.assertIn("readFrame(&statement.select,32,true,.{.work=work})", direct)
        frame = function_flow(source, "readFrame")
        self.assertIn("work.frame(select)", frame)
        self.assertIn(
            "readFrame(query,depth-1,false,inputs)",
            function_flow(source, "visitNested"),
        )
        pgwire = (ROOT / "antfly/src/api/sql/transport/pgwire.zig").read_text()
        self.assertEqual(pgwire.count("try applyReadWork("), 2)
        self.assertIn(
            "source.managed_read.work.retained_keys",
            function_flow(pgwire, "applyReadWork"),
        )
        self.assertNotIn("managed_read.group_keys", pgwire)
        for predicate in (
            "!directJoin(inputs,source,depth-1)",
            "!readFrame(cte.query,depth-1,false,inputs)",
            "!readFrame(operation.left,depth-1,false,inputs)",
            "!readFrame(operation.right,depth-1,false,inputs)",
            "!readFrame(arm,depth-1,false,inputs)",
            "if(!outeror!directOutput(inputs,select,column,expr,&aggregate))returnfalse;",
        ):
            self.assertIn(predicate, frame)
        self.assertIn(
            "readFrame(frame.query,depth-1,false,inputs)",
            function_flow(source, "directJoin"),
        )
        output = function_flow(source, "directOutput")
        guards = output[
            output.index("if(ScalarInputs.outputCipher(expr)!=null)") : output.index(
                "ScalarInputs.visitOutput(inputs,expr)"
            )
        ]
        self.assertIn(
            "if(select.distinct!=nullorselect.count_allorselect.group_by.len!=0orselect.having!=null)returnfalse;",
            guards,
        )
        self.assertIn(
            "aggregate.*=hasAggregate(select.columns);if(aggregate.*.?)returnfalse;",
            guards,
        )
        self.assertIn(
            "if(order.position!=nullorstd.mem.eql(u8,order.field,column.aliasorelseexpr.call.name))returnfalse;",
            guards,
        )

    def test_managed_output_grants_cover_only_selected_private_inputs(self):
        source = (
            ROOT / "antfly/src/api/sql/execution/managed_relation.zig"
        ).read_text()
        bind = function_flow(source, "bind")
        # The first lookup exposes names for disambiguation. Only resolved
        # and authorized physical projections may reach a prepared binding.
        start = bind.index(
            "constdiscovery=action==.readandroot.managed_read.bind_inputs;"
        )
        grant = bind.index("vargrants:u64=0;", start)
        for check in (
            "if(action==.readand!discovery)",
            "if(projection.wildcardorprojection.expression!=null)returnerror.Forbidden;",
            "columnOrdinal(protected_names,projection.field)orelsereturnerror.CatalogGenerationChanged;",
            "if(selected.isSet(ordinal))returnerror.InvalidSqlBackendResponse;",
            "selected.set(ordinal);",
        ):
            self.assertIn(check, bind[start:grant])
        visible = bind.index(
            "if(!writingand!discoveryand!selected.isSet(ordinal))continue;", grant
        )
        for check in (
            "if(!discoveryand!selected.isSet(ordinal))continue;",
            "constdecryptor=if(separate_roles)|roles|roles[ordinal]elsedefinition.decryptororelsecontinue;",
            "if(!root.context.forbid_managed_field_decryption){"
            "for(authority.roles)|role|{if(std.mem.eql(u8,&role.instance,&decryptor)){"
            "grants|=@as(u64,1)<<@intCast(ordinal);",
            "if(!discoveryand@as(u64,selected.mask)&~grants!=0)returnerror.Forbidden;",
        ):
            self.assertIn(check, bind[grant:visible])
        self.assertIn(".managed_read_pending=discovery,", bind)
        self.assertIn(".managed_read_grants=if(discovery)grantselse0,", bind)
        self.assertIn("if(!discovery)tryroot.recordPreparedBinding(a,binding);", bind)
        callback = function_flow(source, "authorizeManagedRead")
        capture = callback.index("tryroot.recordPreparedBinding(a,table.*);")
        for check in (
            "trytable.requireManagedAdmission();",
            "!root.managed_read.bind_inputs",
            "revision!=scope.revision",
        ):
            self.assertIn(check, callback[:capture])
        projections = bind.index("varselected_iter=selected.iterator(.{});", visible)
        published = bind.index(".managed_private_projections=projections,", projections)
        self.assertIn(
            "projections[projection_index]=trya.dupe(u8,protected_names[ordinal]);",
            bind[projections:published],
        )

    def test_managed_reads_revalidate_before_release(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        document = function_flow(server, "readResolvedManagedDocumentPoint")
        read = document.index("client.read(")
        self.assertIn("ManagedReadFence.capture(", document[:read])
        self.assertIn(
            "fence.confirm(context)",
            document[read : document.index("returnresult;", read)],
        )
        admit = function_flow(server, "admitManagedSqlPoint")
        route = admit.index("self.resolveManagedPointRoute(")
        self.assertIn("ManagedReadFence.capture(identity)", admit[:route])
        self.assertIn(".fence=fence", admit[route:])
        point = function_flow(server, "readManagedSqlPoint")
        read = point.index("client.read(")
        self.assertIn("self.admitManagedSqlPoint(", point[:read])
        absent = point.index("returnnull;", read)
        self.assertIn("tryadmitted.fence.confirm(context)", point[read:absent])
        self.assertIn(
            "tryadmitted.fence.confirm(context)",
            point[absent : point.index("returnresult;", absent)],
        )
        for name in (
            "prepareManagedRelationalOperation",
            "readManagedRelationalOperation",
        ):
            flow = function_flow(server, name)
            self.assertIn(
                "self.admitManagedSqlPoint(",
                flow[: flow.index("self.readAdmittedManagedOperation(")],
            )
        ticket = function_flow(server, "readAdmittedManagedOperation")
        self.assertIn(
            "tryadmitted.fence.confirm(context)",
            ticket[
                ticket.index(".readOperation(") : ticket.index("returnobservation;")
            ],
        )
        ranges = server[server.index("pub const ManagedSqlRange = struct") :]
        for name, call in (("readPage", ".exchange("), ("readShard", ".fetch(")):
            flow = function_flow(ranges, name)
            self.assertIn("self.fence.confirm(context)", flow[flow.index(call) :])

        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        for name in ("streamRetainedManagedRange", "streamManagedRange"):
            flow = function_flow(runtime, name)
            delivery = flow.index("writeManagedRangePage(")
            self.assertIn(
                "checkManagedRangeRoute(", flow[flow.index("cursor.next(") : delivery]
            )
            self.assertIn("checkManagedRangeRoute(", flow[delivery:])

    def test_document_and_lineage_reads_check_admission_after_projection(self):
        source = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        for handler, read in (
            ("getDocumentArtifactManifest", "handleDocumentArtifactManifest"),
            ("listDocumentArtifactManifests", "handleDocumentArtifactManifests"),
            (
                "getDocumentArtifactReprocessJob",
                "handlePublicDocumentArtifactReprocessJob",
            ),
            ("getArtifactDependencies", "handlePublicArtifactDependencies"),
            ("analyzeDependencyImpact", "handlePublicDependencyImpact"),
            ("getTableRepairJob", "handlePublicTableRepairJob"),
        ):
            flow = function_flow(source, handler)
            start = flow.index(read + "(")
            self.assertIn(
                "ManagedReadFence.agent(authenticated_identity)", flow[:start]
            )
            self.assertIn(
                "returnreleaseArtifactRead(ctx,admission,&resp)", flow[start:]
            )
            self.assertNotIn("respondOwnedApiResponse(", flow)
        release = function_flow(source, "releaseArtifactRead")
        check = release.index("live.checkAgent()")
        self.assertIn("resp.deinit(ctx.allocator)", release[check:])
        self.assertLess(check, release.index("respondOwnedApiResponse("))
        for handler in (
            "lookupKeyImpl",
            "lookupManagedDocument",
            "lookupNativeDocument",
        ):
            flow = function_flow(source, handler)
            self.assertGreater(flow.count("formatDocumentLookup("), 0)
            self.assertEqual(
                flow.count("formatDocumentLookup("),
                flow.count("formatDocumentLookup(ctx,admission,"),
            )
            self.assertIn("releaseDocumentAbsence(ctx,admission)", flow)
            self.assertNotIn("ctx.status(404)", flow)
            self.assertNotIn("textResponse(ctx,404,", flow)
        missing = function_flow(source, "releaseDocumentAbsence")
        self.assertLess(missing.index("live.checkAgent()"), missing.index("ctx,404,"))
        document = function_flow(source, "formatDocumentLookup")
        self.assertLess(
            document.index("live.checkAgent()"), document.index("ctx.setHeader(")
        )

    def test_http_sql_revocation_fences_streamed_and_materialized_results(self):
        source = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        release = source.split("const SQLReadRelease = struct", 1)[1]
        gate = function_flow(release, "init")
        self.assertIn("managed_writeorcompiled.requiresWriteAdmission()", gate)
        self.assertIn("ManagedReadFence.agent(identity)", gate)
        denied = function_flow(release, "denied")
        self.assertIn("live.checkAgent()", denied)
        self.assertIn("sqlConnectionError(ctx,error.Forbidden)", denied)
        send = function_flow(release, "send")
        self.assertLess(send.index("self.denied(ctx)"), send.index("jsonResponse("))
        run = function_flow(source.split("const SQLJob = struct", 1)[1], "runChecked")
        self.assertLess(
            run.index("self.read_release=SQLReadRelease.init(self.adapter.identity.*"),
            run.index("self.adapter.execute("),
        )

        # All worker outcomes join before the caller receives even an error.
        # The non-streaming fallback must pass the same gate after encoding.
        delivery = function_flow(source, "executeSQLModeOwned")
        delivery = delivery[delivery.rindex("job.done.waitUncancelable(ctx.io)") :]
        self.assertLess(
            delivery.index("job.read_release.denied(ctx)"),
            delivery.index("sql_execution.httpStatus(err)"),
        )
        results = delivery[delivery.index("if(job.encoded_read)|encoded|return") :]
        self.assertIn("returnjob.read_release.send(ctx,200,encoded)", results)
        self.assertIn(
            "returnjob.read_release.send(ctx,response_status,encoded)", results
        )
        self.assertNotIn("jsonResponse(ctx,", results)

    def test_revocable_scan_pages_are_bounded_and_confirmed_before_headers(self):
        source = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        scan = function_flow(source, "scanKeysImpl")
        capture = scan.index("ManagedReadFence.agent(authenticated_identity)")
        self.assertLess(capture, scan.index("lake_table_reads.zig"))
        self.assertIn(
            "protected_page=admission!=nullorrow_policy_proof!=nullorrow_filter_json!=null",
            scan,
        )
        self.assertIn("ScanResponseCapture.initProtected(alloc)", scan)
        self.assertIn("if(protected_page)page.sink()elsestream.sink()", scan)
        for body in ("ndjson", "result.ndjson", "page.bytes.items", "null"):
            self.assertIn(f"releaseScanPage(ctx,admission,{body},relational)", scan)
        # The streaming sink can now publish a buffered prefix. Its final
        # flush must remain unreachable for protected and missing pages.
        delivery = scan[scan.index("source.scanStream(") :]
        absent = "returnreleaseScanPage(ctx,admission,null,relational)"
        self.assertIn("error.TableNotFound=>" + absent, delivery)
        self.assertIn(
            "if(!found){if(stream.writer!=null)returnerror.TableNotFound;"
            + absent
            + ";}",
            delivery,
        )
        protected = delivery.index(
            "if(protected_page)returnreleaseScanPage(ctx,admission,page.bytes.items,relational);"
        )
        self.assertLess(protected, delivery.index("stream.publish()"))
        self.assertLess(protected, delivery.index("stream.writer.?.close()"))
        release = function_flow(source, "releaseScanPage")
        confirm = release.index("live.checkAgent()")
        self.assertLess(confirm, release.index("pageorelse"))
        self.assertLess(confirm, release.index("streamResponseWithContentType("))
        self.assertLess(confirm, release.index("writer.write("))

    def test_model_handoffs_recheck_the_original_admission(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        handlers = (api / "httpx_handler.zig").read_text()
        for source, runner in (
            (server, "ServerAgentGenerationRunner"),
            (handlers, "AgentGenerationRunner"),
        ):
            start = source.index(f"const {runner} = struct")
            self.assertIn(
                "admission.checkAgent()", function_flow(source[start:], "check")
            )
        retrieval = (api / "retrieval_agent.zig").read_text()
        call = function_flow(
            retrieval[retrieval.index("pub const GenerationRunner = struct") :],
            "executeChain",
        )
        before, after = call.split("self.vtable.execute_chain(")
        self.assertIn("tryself.check()", before)
        self.assertIn("tryself.check()", after)
        for sink, source, output in (
            ("RetrievalSseSink", handlers, "writeEvent("),
            ("RetrievalA2aSink", server, "queue.artifact("),
        ):
            emit = function_flow(
                source[source.index(f"const {sink} = struct") :], "emitJson"
            )
            if sink == "RetrievalSseSink":
                gate = function_flow(
                    source[source.index(f"const {sink} = struct") :], "revalidate"
                )
                self.assertIn("admission.checkAgent()", gate)
                self.assertIn("tryself.close()", gate)
                self.assertIn("self.revalidate()", emit[: emit.index(output)])
            else:
                self.assertIn("admission.checkAgent()", emit[: emit.index(output)])
        model = function_flow(
            (api / "query_post_processing.zig").read_text(), "applyReranker"
        )
        before, after = model.split("documents.appendHit(")
        self.assertIn("Gate=local.api_query_response.ProviderAdmission;", before)
        for field in (
            ".release=req.derived_release,",
            ".deadline_ns=req.execution_deadline_ns,",
            ".cancellation=req.cancellation,",
        ):
            self.assertIn(field, before[before.index("vargate=Gate{") :])
        self.assertIn("trygate.revalidate()", before)
        self.assertIn(
            "trygate.revalidate()", after[: after.index("rerankContentWithOptions(")]
        )

    def test_buffered_query_routes_validate_original_admission_before_release(self):
        handlers = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        for name in ("globalQuery", "queryTable", "queryBuilderAgent", "mcpRoute"):
            with self.subTest(route=name):
                route = function_flow(handlers, name)
                capture = route.index("ManagedReadFence.agent(authenticated_identity)")
                self.assertLess(route.index("self.authorizeRequest("), capture)
                release = route.index("returnreleaseBufferedRead(ctx,admission,")
                self.assertLess(capture, release)
                if name == "queryBuilderAgent":
                    body = route.index("tryctx.body()")
                    dispatch = route.index(".executeQueryBuilderAgentWithContext(")
                    self.assertLess(capture, body)
                    self.assertIn(".checkAgent()catchreturn", route[body:dispatch])
                    self.assertLess(dispatch, release)
                    self.assertNotIn("ctx.setHeader(", route)
                    self.assertNotIn("ctx.response.", route)
        release = function_flow(handlers, "releaseBufferedRead")
        revoke = release.index("live.checkAgent()catch")
        adopt = release.index("respondOwnedContextualResponse(")
        self.assertIn("resp.deinit(alloc)", release[revoke:adopt])
        self.assertIn("jsonErrorResponse(ctx,403,", release[revoke:adopt])
        self.assertIn("jsonErrorResponse(ctx,404,", release[revoke:adopt])
        self.assertNotIn("ctx.setHeader(", release[:adopt])

    def test_generation_attempts_keep_the_original_admission(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        handlers = (api / "httpx_handler.zig").read_text()
        for source, runner in (
            (server, "ServerAgentGenerationRunner"),
            (server, "QueryBuilderGenerationRunner"),
            (handlers, "AgentGenerationRunner"),
        ):
            start = source.index(f"const {runner} = struct")
            call = function_flow(source[start:], "executeChain")
            self.assertIn("ManagedReadFence.generationControl(&runner.admission)", call)
        builder = function_flow(server, "executeQueryBuilderAgentWithContext")
        self.assertIn("ManagedReadFence.agent(authenticated_identity)", builder)
        self.assertIn(".admission=admission", builder)
        self.assertIn(
            "live.checkAgent()",
            builder[
                builder.index(
                    "record_json.valueAlloc(self.alloc,response,"
                ) : builder.index("returncontextual_operations.json(")
            ],
        )
        runtime = (ROOT / "antfly-embedded/src/generating/mod.zig").read_text()
        chain = function_flow(runtime, "executeChainWithOptions")
        self.assertIn("tryself.options.authorization.check()", chain)
        self.assertIn(".check_fn=Control.check", chain)
        self.assertIn("tryeffective.authorization.check();returnresult;", chain)
        gate = runtime[runtime.index("const AuthorizedAttempt = struct") :]
        before, after = function_flow(gate, "before").split("tryself.inner.before(")
        self.assertIn("tryself.authorization.check()", before)
        self.assertIn("errdeferself.inner.after(self.inner.ptr,null)", after)
        self.assertIn("tryself.authorization.check()", after)
        dispatch = function_flow(gate, "generate")
        self.assertIn("AuthorizedAttempt{.authorization=self.authorization", dispatch)
        self.assertIn("constobserver=gate.observer()", dispatch)
        library = (ROOT.parent / "lib/generating/src/mod.zig").read_text()
        for function, loop, handoff in (
            ("executeChainInternal", "for(chain,0..)", "factory.create("),
            ("executeWithRetry", "while(true)", "generator.generate("),
        ):
            flow = function_flow(library, function)
            self.assertIn(
                "trycontrol.check()", flow[flow.index(loop) : flow.index(handoff)]
            )

    def test_document_confirmation_covers_remote_reads_and_writes(self):
        src = ROOT / "antfly/src"
        server = (src / "api/http_server.zig").read_text()
        for name in (
            "readResolvedManagedDocumentPoint",
            "writeManagedDocumentPoint",
            "writeManagedDocumentBatch",
        ):
            flow = function_flow(server, name)
            self.assertLess(
                flow.index("ManagedReadFence.capture("),
                flow.index("signManagedDocumentPointGrant("),
            )
            self.assertIn("fence.register(", flow)
            self.assertIn("releaseDocumentGrant(", flow)
            self.assertIn(".confirmation=confirmation", flow)
        runtime = (src / "data/runtime.zig").read_text()
        read = function_flow(runtime, "readManagedPointWithIssuer")
        before, after = read.split("ranges.readPointRow(")
        self.assertIn("confirmManagedDocument(", before)
        self.assertIn(
            "confirmManagedDocument(", after[: after.index("resultorelsereturnnull")]
        )
        write = function_flow(runtime, "writeManagedRowsWithIssuer")
        self.assertLess(
            write.index("confirmManagedDocument("),
            write.index("ranges.writePointRowsWithOperation("),
        )

    def test_raft_placement_observer_shares_the_live_publication_lock(self):
        src = ROOT / "antfly/src"
        runtime = (src / "data/runtime.zig").read_text()
        sync = function_flow(runtime, "syncDataRaftFromSnapshotLocked")
        publish = sync.index("reconcile.publishLive(")
        observer = sync.index("provider.bindPlacements(")
        self.assertLess(publish, observer)
        self.assertLess(observer, sync.index("reconcile.prepareRetirementsDurable("))
        lock = sync.rindex("lockAtomic(&self.data_raft_mutex);", 0, publish)

        # Publication and observer binding are atomic. Placement reads borrow
        # the arrays, so both reader locks must also cover serialization.
        def assert_locked(flow, mutex, start, use, through):
            self.assertLess(start, use)
            self.assertLess(use, through)
            unlock = f"self.{mutex}.unlock();"
            self.assertIn("defer" + unlock, flow[start:use])
            self.assertEqual(flow[start:through].count(unlock), 1)
            depth = 0
            for token in flow[start:through]:
                depth += (token == "{") - (token == "}")
                self.assertGreaterEqual(depth, 0, f"{mutex} released before last use")

        assert_locked(sync, "data_raft_mutex", lock, publish, observer)
        reader = (src / "internal/raft_placement.zig").read_text()
        dispatch = function_flow(reader, "read")
        self.assertIn(
            'returnBoundary.call("read",self.boundary_dispatch,self.read_fn,.{self.ptr,alloc,request})',
            dispatch,
        )
        self.assertIn(".read_fn=Adapter.read", function_flow(reader, "bind"))
        read = function_flow(reader[reader.index("fn bind(") :], "read")

        def acquisition(mutex):
            return read.index(
                f"if(!self.{mutex}.tryLock())returnerror.PlacementNotReady;"
            )

        reconcile = acquisition("data_raft_reconcile_mutex")
        intent = read.index("self.last_data_raft_local_intents")
        live = acquisition("data_raft_mutex")
        placement = read.index("provider.placementAt(")
        serialize = read.index("returnstd.json.Stringify.valueAlloc(a,view,")
        self.assertLess(intent, live)
        assert_locked(read, "data_raft_reconcile_mutex", reconcile, intent, serialize)
        assert_locked(read, "data_raft_mutex", live, placement, serialize)
        handler = (src / "api/httpx_handler.zig").read_text()
        endpoint = function_flow(handler, "internalRaftPlacement")
        check = endpoint.index(
            "if(!identity.is_internal_service)returntextResponse(ctx,403,"
        )
        self.assertLess(endpoint.index("authenticateInternalServiceRequest("), check)
        self.assertLess(check, endpoint.index("reader.read("))
        self.assertNotIn("reader.read_fn(", endpoint)

    def test_managed_raft_wal_uses_shared_admission_for_open_and_staging(self):
        src = ROOT / "antfly/src"
        replica = (src / "data/managed_replica.zig").read_text()
        options = function_flow(replica, "walOptions")
        self.assertIn("Journal.bindPolicy(", options)
        self.assertIn("self.wal.keyring_path,access,wrapping_key_id", options)
        for method in ("openOwners", "seedCohortWal"):
            with self.subTest(method=method):
                flow = function_flow(replica, method)
                self.assertIn("keys.walOptions(", flow)
                self.assertNotIn(".directory_keyring=", flow)
        for entry, owner in (
            ("openBoundPlacement", "openPhysicalPlacement"),
            ("openCohortFor", "reopenCheckpointOwners"),
        ):
            with self.subTest(entry=entry):
                self.assertIn(owner + "(", function_flow(replica, entry))
        for method in (
            "openPhysicalPlacement",
            "publishCohortCandidate",
            "reopenCheckpointOwners",
            "prepareIncomingGeneration",
            "prepareIncomingWal",
            "installSuccessor",
            "requirePriorExit",
            "verifyReclaimableNative",
        ):
            with self.subTest(method=method):
                self.assertIn("ReplicaKeys.resolve(", function_flow(replica, method))
        policy = (src / "storage/replica_protection.zig").read_text()
        journal = policy[policy.index("pub const Journal =") :]
        for method in ("bind", "bindPolicy"):
            flow = function_flow(journal, method)
            self.assertLess(flow.index("validateUnbound("), flow.index("install("))

    def test_quepaxa_outbox_enrollment_preserves_shared_api_sessions(self):
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        start = function_flow(runtime, "runFromIterator")
        branch = start.split(
            "if(cli.quepaxa_dataandsession_key!=nulland!trusted_pgwire){", 1
        )[1].split("varsession_backend:", 1)[0]
        self.assertIn("BackendHandle.open(alloc,sessions_path,", branch)
        self.assertIn(".directory_key=session_key", branch)
        self.assertIn("outbox.close()", branch)
        self.assertIn(
            "if(trusted_pgwire)tryantfly.lsm_backend.BackendHandle.open", start
        )
        self.assertIn(".session_store=if(durable_sessions)|*store|storeelsenull", start)

    def test_paired_agent_backup_is_sealed_before_publication_and_admission(self):
        src = ROOT / "antfly/src/metadata"
        backup = (src / "agent_backup.zig").read_text()
        self.assertIn(
            "ANTFLY_AGENT_BACKUP_KEYRING", function_flow(backup, "backupKeys")
        )
        export = function_flow(backup[backup.index("pub const Cut =") :], "write")
        self.assertIn("archive.Sealer.init(", export)
        self.assertIn("initHasher(&sealed.interface,startTag(key)", export)
        order = [
            export.index("sealed.finish()"),
            export.index("sealed.completedDependency()"),
            export.index("destination.link("),
            export.index("syncDirectoryHandlePortable("),
            export.index("returnregistration;"),
        ]
        self.assertEqual(order, sorted(order))
        self.assertNotIn("file_writer.interface.writeAll(", export)
        restore = function_flow(backup[backup.index("const OpenedBackup =") :], "open")
        self.assertIn("archive.Opener.init(", restore)
        self.assertLess(
            restore.index("opener.nextFrame()"),
            restore.index(
                ".registration=try(tryopener.completedDependency()).register(a)"
            ),
        )
        self.assertNotIn("createFile", restore)
        self.assertIn("std.crypto.secureZero(u8,self.payload)", backup.replace(" ", ""))
        for filename in ("runtime.zig", "quepaxa_jobs.zig"):
            source = (src / filename).read_text()
            self.assertIn("backup.Package.openFile(", source)
            self.assertNotIn("backup.Package.open(", source)
        for method in ("stageFreshVoter", "admitFreshVoter"):
            self.assertIn(
                "image:*constPackage.FileImage", function_flow(backup, method)
            )

    def test_raft_catalog_protection_follows_live_and_recovery_opens(self):
        src = ROOT / "antfly/src"
        metadata = src / "metadata"
        policy = (metadata / "raft_protection.zig").read_text()
        journal = function_flow(policy, "journal")
        self.assertIn("ANTFLY_RAFT_METADATA_KEYRING", journal)
        shared = (src / "storage/replica_protection.zig").read_text()
        self.assertIn(
            "Journal.bindCatalog(&cfg.wal,owner,catalog,path,provision)", journal
        )
        bind = function_flow(shared, "bindCatalog")
        self.assertLess(
            bind.index("validateUnbound("), bind.index("catalog.encode(buffer,.wal)")
        )
        projection = function_flow(policy, "openProjection")
        self.assertLess(
            projection.index(
                "MetadataProjection.inheritCatalog(&cfg,&owner,&state.wal)"
            ),
            projection.index("storage.ApplyStore.init("),
        )
        inherit = function_flow(shared, "inheritCatalog")
        for check in (
            "RaftCatalog.parseJournal(keys.owner)",
            "Journal.validateBoundWriter(wal)",
        ):
            self.assertLess(
                inherit.index(check), inherit.index("projection.bindProjection(")
            )
        self.assertIn(
            "keys.keyring_path,keys.create_if_missing,keys.wrapping_key_id", inherit
        )
        host = (metadata / "quepaxa_replica_host.zig").read_text()
        qp = function_flow(host, "openProjectionMode")
        select = function_flow(host, "bindLocalProjection")
        self.assertIn("ANTFLY_QUEPAXA_METADATA_KEYRING", select)
        self.assertIn("QuePaxa.fromConfig(cfg)", select)
        self.assertIn(
            "identity.bindProjection(store_cfg,projection_owner,keyring_path,pending,null)",
            select,
        )
        self.assertLess(
            qp.index("bindLocalProjection(&store_cfg,&projection_owner,cfg,pending)"),
            qp.index("storage.ApplyStore.init("),
        )
        for flow in (journal, projection, qp, select):
            self.assertNotIn(".directory_keyring=", flow)
        binding = function_flow(shared, "bindProjection")
        self.assertIn(".wrapping_key_id=wrapping_key_id", binding)
        embedded = ROOT / "antfly-embedded/src"
        mount = function_flow(
            (embedded / "common/directory_key_mount.zig").read_text(), "initReplica"
        )
        self.assertIn(".wrapping_key_id=binding.wrapping_key_id", mount)
        for path in (
            embedded / "storage/wal.zig",
            metadata / "storage/apply_store.zig",
        ):
            self.assertIn("Mount.initReplica(", path.read_text())
        for check in (
            "options.directory_keyring!=null",
            "options.borrowed_store!=null",
            "options.no_sync",
            "options.read_onlyandprovision",
            "keyring.len==0",
            "catalog.encode(buffer,.apply)",
            "replica.encode(buffer,.metadata)",
        ):
            self.assertLess(
                binding.index(check), binding.index("options.directory_keyring=")
            )

        runtime = (metadata / "runtime.zig").read_text()
        start = function_flow(
            runtime[runtime.index("pub const Server = struct") :], "init"
        )
        self.assertIn(
            "catalog_protection.journal(&result.factory.catalog_owner,", start
        )
        self.assertIn("cfg.replica_state_backend!=.wal", start)
        self.assertIn(".wal_replica_state=catalog_wal", start)
        host = function_flow(
            (src / "raft/managed_host.zig").read_text(), "prepareHostDeps"
        )
        for check in (
            "RaftCatalog.parseJournal(keys.owner)",
            "cfg.metadata_group_id!=catalog_owner.group",
            "cfg.local_node_id!=catalog_owner.node",
        ):
            self.assertLess(host.index(check), host.index(".openProjection("))
        self.assertIn(".openProjection(alloc,options,wal_replica_state_cfg)", host)
        self.assertNotIn("metadata_storage.RaftApplyStore.init(", host)

        backup = (metadata / "agent_backup.zig").read_text()
        for method, group, provision in (
            ("stageFreshVoter", "expected.metadata_group,node", "true"),
            ("admitFreshVoter", "expected.metadata_group,node", "false"),
            ("restore", "self.group,self.node", "false"),
        ):
            with self.subTest(method=method):
                flow = function_flow(backup, method)
                self.assertIn(
                    f"catalog_protection.journal(&owner,{group},{provision})", flow
                )
                self.assertIn("WalReplicaState.init(a,layout,state)", flow)
                self.assertIn("catalog_protection.openProjection(a,", flow)
                self.assertNotIn("ApplyStore.init(", flow)
                if method != "restore":
                    self.assertNotIn("Wal.open(", flow)
                    self.assertIn("replica_wal.zig", flow)
                    self.assertIn("quepaxa_replica_host.zig", flow)

    def test_protected_snapshot_staging_checks_format_before_writes(self):
        src = ROOT / "antfly/src"
        catalog = (src / "metadata/quepaxa_replica_host.zig").read_text()
        stage = function_flow(catalog, "stageCatalogSnapshot")
        self.assertIn("varsource=donor;", stage)
        self.assertEqual(stage.count(".required_snapshot_prefix="), 1)
        self.assertLess(
            stage.index(
                "source.history.transfer.required_snapshot_prefix="
                "trymetadata_snapshot.requiredPrefix(self.log.config)"
            ),
            stage.index("trysource.stageSnapshot("),
        )
        for name, donor, publish in (
            ("installLiveDonor", "donor", "self.publishLiveGenerationLocked("),
            ("writeCatalogGeneration", "source", "generation.publishTracked("),
        ):
            flow = function_flow(catalog, name)
            load = flow.index("tryself.loadCatalogCheckpoint(dir,generation,key)")
            self.assertLess(
                flow.index(f"tryself.stageCatalogSnapshot({donor},dir)"), load
            )
            self.assertLess(load, flow.index(publish))
            self.assertNotIn(".downloadVoterSnapshot", flow)
            self.assertNotIn(".stageSnapshot(", flow)
        load = function_flow(catalog, "loadCatalogCheckpoint")
        self.assertIn("trymetadata_snapshot.Snapshot.openGeneration(", load)
        self.assertIn("trymetadata_snapshot.protection(&owner,cfg)", load)
        snapshot = (src / "metadata/quepaxa_snapshot.zig").read_text()
        prefix = function_flow(snapshot, "requiredPrefix")
        self.assertIn("protection(&owner,cfg)", prefix)
        # Plaintext AFRSPAY files have the same magic. Require the complete
        # encrypted format prefix from the writer, including its version.
        self.assertIn("&protected.protected_prefix", prefix)
        replica = (src / "data/quepaxa_replica.zig").read_text()
        for name in ("prepareSnapshotCatchUp", "openReplica"):
            flow = function_flow(replica, name)
            self.assertIn("snapshot_transfer_configured", flow)
            self.assertIn(
                "required_snapshot_prefix=Snapshot.protected_native_magic", flow
            )
        catch_up = function_flow(replica, "prepareSnapshotCatchUp")
        self.assertLess(
            catch_up.index("donor.history.transfer.required_snapshot_prefix="),
            catch_up.index("trydonor.stageSnapshot("),
        )
        peer = (src / "quepaxa/peer.zig").read_text()
        self.assertIn(
            "tryself.history.transfer.stageVoterSnapshot(",
            function_flow(peer, "stageSnapshot"),
        )
        client = (src / "quepaxa/handoff_client.zig").read_text()
        stage = function_flow(client, "stageVoterSnapshot")
        self.assertLess(
            stage.index(
                "if(!tryself.downloadVoterSnapshotWith(a,io,file,index,progress))"
                "returnerror.ApplicationSnapshotUnavailable;"
            ),
            stage.index("renamePreserve("),
        )
        self.assertIn(
            "self.downloadChunks(a,io,file,index,.voter_snapshot_chunk,progress)",
            function_flow(client, "downloadVoterSnapshotWith"),
        )
        self.assertIn(
            "!std.mem.startsWith(u8,bytes,required))returnerror.InvalidApplicationSnapshot",
            function_flow(client, "requireSnapshotPrefix"),
        )
        for name in ("downloadApplicationSnapshotWith", "downloadChunks"):
            flow = function_flow(client, name)
            self.assertLess(
                flow.index("tryself.requireSnapshotPrefix("),
                flow.index("file.writePositionalAll("),
            )
        # A resumed spool can predate protected enrollment. Require a fresh
        # on-disk prefix check before any bytes can be appended.
        # A donor may finish the last reply after the owner was canceled.
        # Check even on an HTTP refusal that might trigger inline fallback.
        call = function_flow(client, "call")
        response = call.index("self.transport.execute(")
        active = call.index("tryself.context.ensureActive();", response)
        self.assertLess(active, call.index("if(response.status!=200)", response))
        chunks = function_flow(client, "downloadChunks")
        self.assertLess(
            chunks.index("tryself.context.ensureActive();"),
            chunks.index("spool_state.load(io)"),
        )
        before = chunks[: chunks.index("file.writePositionalAll(")]
        resume = before.index(
            "if(chunk.offset!=0andself.required_snapshot_prefix!=null)"
        )
        header = before.index("file.readPositionalAll(io,header", resume)
        compare = before.index(
            "!std.mem.eql(u8,header[0..required.len],required)", header
        )
        invalid = before.index(
            "tryspool_state.clear(io);tryfile.setLength(io,0);returnerror.InvalidApplicationSnapshot;",
            compare,
        )
        self.assertIn(
            "if(chunk.offset==0){tryself.requireSnapshotPrefix(piece.bytes);",
            before[invalid:],
        )
        retained = function_flow(replica, "selectCompactedSuccessor")
        admission = retained.index("self.native_policy.openCompacted(")
        self.assertLess(admission, retained.index("retained_copy.*="))
        self.assertIn("compactionCut(config,anchor)", retained[admission:])
        reopen = function_flow(replica, "openReplica")
        check = reopen.index("self.openSuccessorSnapshot(")
        promote = reopen.index("promote_staged_snapshot=staged")
        self.assertIn("Results.verifySnapshotFile(", reopen[check:promote])
        self.assertIn("Checkpoint.verifySnapshotCut(", reopen[check:promote])

    def test_catalog_rebuild_inherits_replica_protection(self):
        src = ROOT / "antfly/src/metadata"
        rebuild = (src / "quepaxa_rebuild.zig").read_text()
        seed = function_flow(rebuild, "seed")
        replay = function_flow(rebuild, "rebuildPlanned")
        stage = function_flow(rebuild, "stageGeneration")
        verify = function_flow(rebuild, "verifyCandidate")
        finish = function_flow(rebuild, "finish")
        self.assertIn("rebuildPlanned(", function_flow(rebuild, "rebuild"))
        self.assertNotIn("WAL.open(", seed)
        self.assertNotIn("exportHotStandbyCheckpoint(", rebuild)
        self.assertLess(
            seed.index("replica_wal.open("), seed.index("log.copyDecisions(")
        )
        self.assertLess(
            seed.index("replica.openProjection("),
            seed.index("fresh.copyHotStandbyCheckpoint("),
        )
        self.assertLess(
            seed.index("catalog.verifiedAppliedIndex("),
            seed.index("genesis.finishReplacement("),
        )
        store = (src / "storage/apply_store.zig").read_text()
        for name in ("copyHotStandbyCheckpoint", "importHotStandbyCheckpoint"):
            self.assertIn("self.importCheckpointRows(", function_flow(store, name))
        self.assertIn("log.applyOne(", function_flow(rebuild, "applyThrough"))
        self.assertLess(
            replay.index("catchUpSurvivor("), replay.index("settleOfflinePair(")
        )
        catch_up = function_flow(rebuild, "catchUpSurvivor")
        self.assertLess(
            catch_up.index(".catch_up=recipient"), catch_up.index("operation.open(")
        )
        self.assertIn("recipient.profile.voter_generation,plan.prior", stage)
        self.assertLess(
            replay.index("applyThrough(rebuilt,anchor)"),
            replay.index("operation.finish(io,rebuilt,anchor)"),
        )
        self.assertLess(
            replay.index("operation.finish(io,rebuilt,anchor)"),
            replay.index("Dir.renamePreserve("),
        )
        self.assertLess(
            replay.index("stageGeneration("),
            replay.index("operation.finish(io,slot.*.?,anchor)"),
        )
        self.assertIn("snapshots.protection(", stage)
        self.assertIn("snapshots.Snapshot.openGeneration(", verify)
        self.assertIn("replica_wal.readRetained(", verify)
        self.assertIn("confirmCompactedApplication(", verify)
        publication = stage.index("selected.publishTracked(")
        for check in (
            "writeCaughtUpVoter(",
            "writeCompactedVoter(",
            "verifyCandidate(",
            "plan.pending(",
        ):
            self.assertLess(stage.index(check), publication)
        self.assertLess(
            finish.index("publish(io,root,"),
            finish.index("dir.deleteFile(io,pending_name)"),
        )
        self.assertIn("error.CatalogRebuildPending", function_flow(rebuild, "peerKey"))
        sealed = (src / "quepaxa_catalog_checkpoint.zig").read_text()
        selection = function_flow(sealed, "open")
        self.assertLess(
            selection.index("runtime.lockMetadataRoot("),
            selection.index("replica.lockReplica("),
        )
        self.assertIn("held.requireCurrent(io)", function_flow(sealed, "check"))
        self.assertIn("tryRebuild.acquire(", replay)
        self.assertLess(stage.index("plan.requireCurrent(io)"), publication)
        self.assertGreater(stage.rindex("plan.requireCurrent(io)"), publication)
        inspection = function_flow(sealed, "inspect")
        swap = inspection.index("files.moveStaging(")
        self.assertLess(inspection.rindex("selection.check(io,input,source)"), swap)
        self.assertGreater(
            inspection.index("selection.check(io,input,installed)"), swap
        )
        self.assertIn("protected.verifyInspected(", inspection)
        self.assertLess(
            inspection.index("protected.rewrapInspected("),
            inspection.index("files.moveStaging("),
        )
        host = (src / "quepaxa_replica_host.zig").read_text()
        for entry in ("openOnRouter", "openRestoring"):
            self.assertIn("openInternal(", function_flow(host, entry))
        self.assertIn("openProjection(", function_flow(host, "openInternal"))

    def test_journal_enrollment_precedes_recovery_and_plaintext_selection(self):
        src = ROOT / "antfly/src"
        for path, function, admission, use in (
            (
                "raft/storage/wal_replica_state.zig",
                "openOwner",
                "inspectWriter",
                "requireManagedDirectory",
            ),
            (
                "raft/storage/wal_replica_state.zig",
                "openOwner",
                "inspectWriter",
                "WAL.open",
            ),
            (
                "quepaxa/replica_wal.zig",
                "openWithPolicy",
                "inspectWriter",
                "WAL.open",
            ),
            ("quepaxa/replica_wal.zig", "readRetained", "isEnrolled", "WAL.open"),
            (
                "storage/quepaxa_metadata_migration.zig",
                "migrateVoter",
                "isEnrolled",
                "verifyJournal",
            ),
            ("data/quepaxa_history_archives.zig", "audit", "enrollment", "bindJournal"),
        ):
            with self.subTest(path=path):
                flow = function_flow((src / path).read_text(), function)
                self.assertLess(
                    flow.index(f"Journal.{admission}("), flow.index(f"{use}(")
                )

        # A call inside only the unkeyed branch would skip inspection for
        # managed voters, including provisioning of replacement journals.
        writer = function_flow(
            (src / "quepaxa/replica_wal.zig").read_text(), "openWithPolicy"
        )
        self.assertLess(
            writer.index("bindJournal("), writer.index("Journal.inspectWriter(")
        )
        self.assertIn(
            "if(access!=.retained)_=tryprotection.Journal.inspectWriter(io,std.mem.span(path),&options)",
            writer,
        )

    def test_cohort_recovery_carries_its_owner_into_repository_cleanup(self):
        root = ROOT / "antfly/src/api"
        server = (root / "http_server.zig").read_text()
        previous = function_flow(server, "reconcilePreviousRemoteBackup")
        self.assertIn("readClusterBackupAttemptHeadWithCancellation(", previous)
        reconcile = function_flow(server, "reconcileBackupCohortInContext")
        self.assertLess(
            reconcile.index("repository.needsRecovery("),
            reconcile.index("session.resumeFencedCancellation("),
        )
        self.assertLess(
            reconcile.index("session.resumeFencedCancellation("),
            reconcile.index("readClusterManifestFromLocationWithCancellation("),
        )
        acquire = function_flow(server, "acquireClusterBackupMutationLease")
        reclaim = acquire.split("reclaimExpiredClusterBackupAttemptAtLocation(", 1)[1]
        self.assertIn("control.token()", reclaim.split("catch", 1)[0])
        for name in ("fenceBeforeReplacement", "fenceUnpublishedCohortAttempt"):
            call = reconcile.split(name + "(", 1)[1].split(";", 1)[0]
            self.assertIn("checked.deadlineCancellation()", call, name)

        # Retain the same cancellation owner when backup publication is
        # delegated to the coordinator, including cleanup after commit.
        foreground = function_flow(server, "executePublicClusterBackup")
        init = foreground.index("varadapter:BackupAdapter=.{")
        run = foreground.index("backup_runtime.run(&.{.ptr=&adapter,", init)
        self.assertIn(".control=&operation_control,", foreground[init:run])
        self.assertIn(".publish=BackupAdapter.publish,", foreground[run:])
        adapter = server.split("const BackupAdapter = struct {", 1)[1].split(
            "\n    };", 1
        )[0]
        publish = function_flow(adapter, "publish")
        self.assertIn("constctx=from(raw);", publish)
        self.assertLess(
            publish.index("ctx.commit(&decision)"), publish.index("returndecision;")
        )
        commit = function_flow(adapter, "commit")
        control = commit.index("constoperation_control=ctx.control;")
        aggregate = commit.index("publishOwnedClusterManifest(", control)
        committed = commit.index("decision.*=.committed;", aggregate)
        for owner, name, count in (
            (foreground, "deleteClusterBackupAttemptMarker", 2),
            (commit, "publishOwnedClusterManifest", 1),
            (commit, "commitClusterBackupAttemptHeadIfOwned", 1),
            (commit, "cleanupClusterReservationIfOwnedAtLocation", 1),
        ):
            calls = owner.split(name + "(")[1:]
            self.assertEqual(len(calls), count, name)
            if owner is commit and name != "publishOwnedClusterManifest":
                self.assertGreater(commit.index(name + "("), committed)
            for call in calls:
                self.assertIn("operation_control.token()", call.split("catch", 1)[0])

        driver = (root / "backup_cohort_driver.zig").read_text()
        self.assertIn("topologyLookup(", function_flow(driver, "admissionIdentity"))
        self.assertIn("topologyLookup(", function_flow(driver, "prepareSlice"))
        lookup = function_flow(driver, "topologyLookup")
        for field in ("deadline_ns", "deadline_io", "cancellation"):
            self.assertIn(f"=request.{field}", lookup)
        self.assertLess(
            lookup.index("read.lookup("), lookup.rindex("request.ensureActive(")
        )
        self.assertLess(
            lookup.rindex("request.ensureActive("), lookup.index("returnresult;")
        )

        storage = (root / "backups.zig").read_text()
        for name in (
            "deleteClusterBackupAttemptMarker",
            "commitClusterBackupAttemptHeadIfOwned",
            "cleanupClusterReservationIfOwnedAtLocation",
            "reclaimExpiredClusterBackupAttemptAtLocation",
            "recoverClusterDecision",
            "takeExpiredClusterReservationAtLocation",
            "retireCommittedClusterAttempt",
            "releaseCommittedClusterTableWriterStatesWithRoot",
            "releaseTableBackupWriterStateWithRootBudget",
            "retireTableBackupLeaseIfOwnedByAnyAtLocationWithRoot",
            "readClusterWriterLeaseScanCursorWithRootBudget",
            "writeClusterWriterLeaseScanCursorMonotonicWithRootBudget",
            "transitionClusterBackupAttemptHeadIfOwnedWithRoot",
            "deleteClusterBackupAttemptMarkerWithRoot",
            "deleteClusterBackupAttemptMarkerFromBackupRoot",
            "cleanupClusterBackupAttemptByIdAtLocation",
            "cleanupClusterBackupAttemptAtLocation",
            "fenceUnpublishedCohortAttempt",
            "reclaimUnpublishedClusterAttempt",
            "claimExpiredClusterReservationForCleanupWithRoot",
            "resolveClusterReservationAttempt",
            "changeClusterReservationWithRoot",
            "claimExpiredClusterTableWriterLeasesWithRoot",
            "cleanupClusterBackupAttemptIncrementallyWithRoot",
            "cleanupClusterReservationIfOwnedAtLocationWithRoot",
        ):
            flow = function_flow(storage, name)
            self.assertIn("cancellation:CancellationToken", flow, name)
            self.assertNotIn(",.none", flow, name)

    def test_hosted_backup_does_not_require_scheduler_io(self):
        src = ROOT / "antfly-embedded/src/capi/database_backup.zig"
        flow = "".join(token.value for token in tokens(src.read_text()))
        self.assertNotIn("backend_runtime.io(", flow)
        self.assertIn("backend_runtime.filesystemIo(", flow)

    def test_consensus_owners_share_image_classification(self):
        src = ROOT / "antfly/src"
        for path in (
            "raft/managed_host.zig",
            "data/runtime.zig",
        ):
            body = (src / path).read_text()
            self.assertIn(".Image.classify(", body, path)
        for path, method in (
            ("quepaxa/application_snapshot.zig", "validateNative"),
            ("replication/handoff.zig", "requireImageClass"),
        ):
            self.assertIn(
                ".Image.requireNative(", function_flow((src / path).read_text(), method)
            )
        dispatch = function_flow(
            (src / "replication/native_snapshot_delegate.zig").read_text(),
            "requireNative",
        )
        self.assertIn("nativeForManifest(manifest)!=required", dispatch)
        self.assertIn("classify(prefix)", dispatch)
        self.assertIn("actual!=required", dispatch)

    def test_filtered_lookup_capabilities_and_public_entry_points(self):
        # New adapters that promise owner-side filtering need integration coverage.
        capability = "supports_credential_filtered_lookup"
        public = "lookupVisibleDocument"
        raw = "lookupWithReadinessRetry"
        methods = {capability, public, raw}
        seen = Counter()
        for package in ("antfly", "antfly-embedded"):
            root = ROOT / package / "src"
            for path in root.rglob("*.zig"):
                source = path.read_text()
                if not any(method in source for method in methods):
                    continue
                relative = path.relative_to(ROOT).as_posix()
                for owner, method in operations(source, methods):
                    if method in methods:
                        seen[(relative, owner, method)] += 1
        boundary_path = "antfly-embedded/src/api/table_read_source.zig"
        tenant_documents = "antfly/src/api/sql/execution/tenant_documents.zig"
        self.assertEqual(
            seen,
            Counter(
                {
                    ("antfly/src/api/http_server.zig", public, raw): 1,
                    (
                        "antfly/src/api/http_server.zig",
                        "executeMcpGetDocument",
                        public,
                    ): 1,
                    ("antfly/src/api/httpx_handler.zig", "lookupKeyImpl", public): 1,
                    (tenant_documents, "lookup", public): 1,
                    (tenant_documents, "pointMutation", public): 1,
                    (
                        "antfly/src/api/kernel_owner_source.zig",
                        "readSource",
                        capability,
                    ): 1,
                    ("antfly/src/api/table_reads.zig", "source", capability): 3,
                    ("antfly/src/api/table_reads.zig", "physicalSource", capability): 2,
                    (boundary_path, "lookupOptions", capability): 1,
                }
            ),
        )
        boundary = (ROOT / boundary_path).read_text()
        self.assertIn(
            "supports_credential_filtered_lookup:bool=false,",
            "".join(t.value for t in tokens(boundary)),
        )
        guard = function_flow(boundary, "lookupOptions")
        self.assertIn(
            "if(opts.credential_filter_json.len!=0and!self.supports_credential_filtered_lookup)returnerror.UnsupportedCredentialFilter;",
            guard[: guard.index("varfenced=opts")],
        )
        self.assertIn("returnfenced;", guard)
        for name, result, dispatches in (
            ("lookup", "fenced", 1),
            ("lookupGroupLocal", "fenced_opts", 2),
        ):
            flow = function_flow(boundary, name)
            self.assertIn(
                f"const{result}=tryself.lookupOptions(alloc,table_name,key,opts);",
                flow[: flow.index("BoundaryAbi.call(")],
            )
            self.assertEqual(flow.count("BoundaryAbi.call("), dispatches)
            self.assertEqual(flow.count(f"key,{result},consistency"), dispatches)

    def test_captured_group_joins_request_budget_and_keeps_ingress_identity(self):
        boundary = (ROOT / "antfly-embedded/src/api/table_read_source.zig").read_text()
        capture = function_flow(boundary, "lookupCapturedGroup")
        ingress, local = capture.split("varfence=captured;", 1)
        check, read = ingress.split("returnself.lookupGroupLocal(", 1)
        for admission in (
            "captured.validate()",
            "captured.admission_cancellation.check()",
            "@min(deadline,translated)",
            ".request=request.cancellationorelse.none",
            ".admission=captured.admission_cancellation",
            "request.cancellation=pair.token()",
            "constgroup=captured.route.group_id",
            "ingress.metadata_group_id!=captured.metadata_group_id",
            "!std.meta.eql(ingress.metadata_incarnation,captured.metadata_incarnation)",
            "ingress.table_id!=captured.table_id",
            "ingress.topology_epoch!=captured.topology_epoch",
            "!std.meta.eql(ingress.route,captured.route)",
            "returnerror.TopologyChanged",
        ):
            self.assertIn(admission, check)
        self.assertIn("alloc,group,table_name,key,request,consistency", read)
        self.assertIn(
            "fence.admission_cancellation=request.cancellationorelse.none", local
        )
        self.assertIn(
            "fence.admission_deadline_ns=request.execution_deadline_ns", local
        )
        self.assertIn("fence.admission_deadline_io=request.execution_io", local)
        self.assertIn(
            "if(local.vtable.lookup_group_local_routed!=null){local.route_fence=fence;request.route_captured_group=true;}",
            local,
        )
        self.assertIn(
            "local.lookupGroupLocal(alloc,group,table_name,key,request,consistency)",
            local,
        )

    def test_tenant_document_reads_bind_principal_and_caller(self):
        source = (
            ROOT / "antfly/src/api/sql/execution/tenant_documents.zig"
        ).read_text()
        for name, access in (("lookup", "self"), ("pointMutation", "x")):
            flow = function_flow(source, name)
            read = flow.index(f"{access}.server.lookupVisibleDocument(")
            end = flow.index(f".read_index,{access}.context,{access}.caller.*)", read)
            self.assertIn(f"{access}.key(", flow[:read])
            self.assertIn(f".row_policy_principal_proof={access}.proof", flow[:end])
            self.assertIn('.row_policy_database="default"', flow[:end])

    def test_http_and_mcp_recheck_derived_artifacts_before_document_release(self):
        api = ROOT / "antfly/src/api"
        flow = function_flow(
            (api / "http_server.zig").read_text(), "lookupVisibleDocument"
        )
        read = flow.index(".lookupWithReadinessRetry(")
        self.assertIn("request.row_policy_credential=&identity;", flow[:read])
        self.assertIn(".allows=ProducerRead.allowsRead", flow[:read])
        release = flow.index(".filterPublicLookupArtifactProjection(", read)
        response = flow.index("returnresult;", release)
        self.assertIn("result.json=visible;", flow[release:response])
        self.assertIn("result.expected_content_digest=null;", flow[release:response])

    def test_artifact_evidence_reads_keep_the_selected_route_and_request(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        scoped = function_flow(server, "contextGroupRead")
        read = scoped.index("reads.lookupCapturedGroup(")
        self.assertIn("request.ensureActive()", scoped[:read])
        self.assertIn(
            "request.ensureActive()", scoped[read : scoped.index("returnresult;")]
        )
        options = function_flow(server, "artifactReadOptions")
        for binding in (
            ".retry_remote_read_index=true",
            ".execution_deadline_ns=request.deadline_ns",
            ".execution_io=request.deadline_io",
            ".cancellation=request.cancellation",
        ):
            self.assertIn(binding, options)
        self.assertIn("artifactReadOptions(request,query)", scoped[:read])
        wave = server.split("const AudienceWave = struct", 1)[1]
        self.assertIn(
            'reads.lookupCapturedGroup(slot.arena.allocator(),fence,name,"",opts,.read_index)',
            function_flow(wave, "run"),
        )
        audience = function_flow(server, "collectRecordedContextAudience")
        self.assertIn("artifactReadOptions(request,control)", audience)
        self.assertIn('alloc,fence,table,"",control,.read_index', scoped[read:])

        # A private report must authorize the same owner as the public report.
        reports = function_flow(server, "readArtifactDependencies")
        selected = reports.index("route.fence()")
        public = reports.index(
            '.contextGroupRead(a,bounded,fence,table,.{.op="dependencies"'
        )
        self.assertIn("id!=fence.table_id", reports[selected:public])
        self.assertIn(
            '.contextGroupRead(a,bounded,fence,table,.{.op="artifact_dependency_evidence"',
            reports[public:],
        )
        for name, route in (
            ("filterPublicLookupArtifactProjection", "fence,table"),
            ("artifactPendingAlloc", "span.fenceAt(index),source"),
            (
                "handlePublicDependencyImpact",
                "span.fenceAt(shard_index),dependent.name",
            ),
        ):
            with self.subTest(name=name):
                flow = function_flow(server, name)
                self.assertIn(".contextGroupRead(", flow)
                self.assertIn(f",bounded,{route},", flow)
                self.assertNotIn(".lookupGroupLocal(", flow)

    def test_coordinator_control_reads_preserve_the_route_and_authenticate_the_owner(
        self,
    ):
        source = (ROOT / "antfly/src/api/table_reads.zig").read_text()
        validator = function_flow(source, "requireCapturedGroupRead")
        for check in (
            "checkLookupOptionsActive(opts)",
            "group_id!=fence.route.group_id",
            "consistency!=.read_index",
            "constcontrols=table_read_source.PrivateLookup",
            "if(controls.isCapturedGroupRead(key,opts))return;",
            "if(fence.route.execution==.native_localandcontrols.isCapturedNativeStatus(opts))return;",
            "returnerror.InvalidArgument;",
        ):
            self.assertIn(check, validator)
        resident, hosted = source.split(
            "pub const HostedProvisionedTableReadSource =", 1
        )
        local = function_flow(resident, "lookupGroupLocalRouted")
        self.assertIn("self.ensureHotStandbyReadAllowed(consistency)", local)
        self.assertIn("self.routedHostedSource()", local)
        self.assertIn("HostedProvisionedTableReadSource.lookupGroupLocalRouted(", local)
        routed = function_flow(hosted, "lookupGroupLocalRouted")
        validate = routed.index("requireCapturedGroupRead(")
        pin = routed.index("self.bindRouteFence(", validate)
        choose = routed.index("table_router.resolveCapturedGroupRoute(", pin)
        send = routed.index("lookupRemote(routed.internalExecutor()", choose)
        self.assertIn(
            "routed.router.withBudget(.fromRequest(opts))", routed[choose:send]
        )
        self.assertIn(
            "orelsereturnerror.StorageReadTemporarilyUnavailable", routed[choose:send]
        )
        self.assertIn(
            "routed.destinationLookupOptions(opts,destination==.remote)",
            routed[choose:send],
        )
        self.assertIn(
            "if(opts.retry_remote_read_indexandfence.route.execution!=.native_local)"
            "returnrouted.lookupReplicatedGroup(alloc,group_id,table_name,key,opts,.read_index);",
            routed[pin:choose],
        )
        binding = function_flow(hosted, "bindRouteFence")
        self.assertLess(
            binding.index("validateCatalogRouteFenceUntil("),
            binding.index("routed.catalog=pinned.source()"),
        )
        destination = function_flow(hosted, "destinationLookupOptions")
        check = destination.index(
            "self.internal_service_secretorelsereturnerror.InternalServiceSecretMissing"
        )
        clear = destination.index("forwarded.route_captured_group=false")
        self.assertIn("if(remote){", destination[:check])
        self.assertIn(
            "if(secret.len==0)returnerror.InternalServiceSecretMissing",
            destination[check:clear],
        )
        # A missing credential is terminal for every voter. Translate it to
        # public unavailability before considering another discovery pass.
        retry = function_flow(hosted, "retryReadIndexLookup")
        self.assertNotIn("error.InternalServiceSecretMissing", retry)
        self.assertIn("else=>returnerr,", retry)
        boundary = (ROOT / "antfly-embedded/src/api/table_read_source.zig").read_text()
        capture = function_flow(boundary, "lookupCapturedGroup")
        attempt = capture.index("local.lookupGroupLocal(")
        refusal = capture.index(
            "if(err==error.InternalServiceSecretMissing)"
            "returnerror.StorageReadTemporarilyUnavailable;",
            attempt,
        )
        self.assertLess(refusal, capture.index("if(attempt!=0", attempt))
        for name, remote in (
            ("lookupViaRoute", "route==.remote"),
            ("lookupAcrossActivePlacements", "true"),
        ):
            flow = function_flow(hosted, name)
            call = flow.index("lookupRemote(self.internalExecutor()")
            self.assertIn(f"self.destinationLookupOptions(opts,{remote})", flow[:call])
            self.assertIn("group_id,table_name,key,forwarded,consistency", flow[call:])
        self.assertIn("group_id,table_name,key,forwarded,.read_index", routed[send:])
        for provider in (
            resident.split("pub const ProvisionedTableReadSource =", 1)[1],
            hosted,
        ):
            direct = function_flow(provider, "lookupGroupLocal")
            self.assertIn(
                "if(opts.route_captured_group)returnerror.CatalogRouteFenceRequired",
                direct,
            )

    def test_unique_index_routing_uses_the_authorized_metadata_group(self):
        api = ROOT / "antfly/src/api"
        source = (api / "relational_index/plan_builder.zig").read_text()
        routes = function_flow(source, "routes")
        self.assertIn(".metadata_group_id=cut.metadata_group_id", routes)
        self.assertIn(".metadata_incarnation=cut.metadata_incarnation", routes)
        self.assertIn("routePlanFromSnapshotWithBudget(", routes)
        self.assertNotIn("prepared_transaction_group_id", source)
        lookup = function_flow(source, "lookup")
        self.assertIn("opts.route_captured_group=true", lookup)
        self.assertIn("reader.route_fence=fence", lookup)
        self.assertIn(".admission_cancellation=context.cancellation", lookup)
        self.assertIn(".admission_deadline_ns=context.deadline_ns", lookup)
        self.assertIn("fence.admission_sql_relation_owner=", lookup)
        self.assertIn("fence.admission_relation_minter=", lookup)

    def test_context_worker_reads_bind_source_and_worker_before_dispatch(self):
        src = ROOT / "antfly/src"
        host = (src / "api/context_host.zig").read_text()
        group = function_flow(host, "groupRead")
        self.assertNotIn("group_for_key_fn", host)
        self.assertIn(".source_table_id=source_id", group)
        self.assertIn(".owner_group_id=group_id", group)
        self.assertIn(".cancellation=cancellation", group)
        call = group.index("p.group_read_fn(")
        self.assertIn("cancellation.check()", group[:call])
        self.assertIn("cancellation.check()", group[call:])
        runtime = (src / "data/runtime.zig").read_text()
        identity = runtime.split("const ContextReadIdentity = struct", 1)[1]
        resolve = function_flow(identity, "resolve")
        for value in (
            "session.groupFence(request.owner_group_id)",
            "session.table_indexes.get(request.owner_table)",
            "session.table_id_indexes.get(table_id)",
            "session.topology_epochs.get(table_id)",
        ):
            self.assertIn(value, resolve)
        confirm = function_flow(identity, "confirm")
        self.assertIn("resolve(&current,request)", confirm)
        for value in ("table_id", "owner_id", "table_epoch", "owner_epoch"):
            self.assertIn(f"self.{value}!=next.{value}", confirm)
        read = function_flow(runtime, "readContextGroup")
        before, after = read.split("reads.lookupCapturedGroup(", 1)
        for step in (
            "RoutingSession.initWithBudget(",
            "ContextReadIdentity.resolve(&session,request)",
            "session.tableRanges(table_id),request.key",
            "session.groupFence(group)",
            "fence.table_id!=table_id",
            "fence.admission_deadline_ns=budget.deadline_ns",
            "fence.admission_cancellation=budget.cancellation",
        ):
            self.assertIn(step, before)
        for option in (
            'alloc,fence,table,"",',
            ".retry_remote_read_index=true",
            ".execution_deadline_ns=budget.deadline_ns",
            ".cancellation=budget.cancellation",
            ".read_index",
        ):
            self.assertIn(option, after)
        self.assertLess(after.index("budget.checkpoint()"), after.index("returnjson"))
        self.assertLess(after.index("identity.confirm("), after.index("returnjson"))

    def test_context_selection_and_hydration_share_the_authorized_source(self):
        src = ROOT / "antfly/src"
        host = (src / "api/context_host.zig").read_text()
        runtime = (src / "data/runtime.zig").read_text()
        self.assertNotIn("reads_fn", host)
        dispatch = function_flow(host, "callWithCancellation")
        for op, following in (
            ("lookup", "query"),
            ("query", "scan"),
            ("scan", "edges"),
            ("request", "topology"),
        ):
            branch = dispatch.split(f".{op}=>", 1)[1].split(f".{following}=>", 1)[0]
            self.assertIn("self.openRead(", branch)
            self.assertIn("deferread.close()", branch)
            self.assertIn("returnread.release(", branch)
            self.assertNotIn("returnhost_json.encodePageAlloc(", branch)
        self.assertIn(".source_table_id=read.table.table_id", dispatch)
        self.assertIn("hydrateMembers(read,", dispatch)
        member = function_flow(host, "hydrateMembers")
        self.assertIn("rows.len!=members.len", member)
        self.assertIn("sourceRowDigest(row.value)", member)
        self.assertIn("&member.source_digest", member)
        lease = function_flow(runtime, "openContextRead")
        self.assertIn("RoutingSession.initWithBudget(", lease)
        self.assertIn("ContextReadIdentity.resolve(&lease.session,request)", lease)
        self.assertIn("lease.routed.catalog=lease.session.catalog()", lease)
        self.assertIn(".reads=lease.routed.source()", lease)
        delivery = function_flow(
            host.split("pub const SourceRead = struct", 1)[1], "release"
        )
        self.assertLess(
            delivery.index("self.validate_fn("), delivery.index("returnbytes")
        )

    def test_index_plan_binds_the_command_before_preparing_the_recovery_token(self):
        src = ROOT / "antfly/src"
        prepare = function_flow(
            (src / "api/relational_index/plan_builder.zig").read_text(), "build"
        )
        command = prepare.index("context.sql_command_fence")
        digest = prepare.index("begin.begin.plan.prepare(")
        self.assertIn(".index_command_fence=command_fence", prepare[command:digest])
        self.assertIn("Token.encode(observation)", prepare[digest:])
        store = (src / "metadata/storage/apply_store.zig").read_text()
        for method in (
            "validateRelationalIndexBegin",
            "beginRelationalIndexPublicationTxn",
        ):
            self.assertIn(
                "validateRelationalIndexBeginTxn(", function_flow(store, method)
            )
        admit = function_flow(store, "validateRelationalIndexBeginTxn")
        self.assertIn("indexPublicationBeginVersion(", admit)
        self.assertIn("command_fence.zig", admit)
        self.assertIn("head.plan_digest,&prepared.head.plan_digest", admit)

    def test_scoped_retirement_uses_the_journal_and_exact_owner(self):
        src = ROOT / "antfly/src"
        sql = function_flow(
            (src / "api/sql/catalog/catalog.zig").read_text(), "submitSchema"
        )
        scoped = sql[sql.index("if(context.sql_command_fence!=null)") :]
        self.assertIn("worker.beginSql(", sql)
        self.assertLess(
            scoped.index(".sql_index_retirement="), scoped.index(".relation_replace=")
        )
        self.assertIn("reply.takeReceipt()", scoped.split(".relation_replace=")[0])
        store = (src / "metadata/storage/apply_store.zig").read_text()
        apply = function_flow(store, "applyJournaledSqlRelationTxn")
        admit = apply.split(".sql_index_retirement=>", 1)[1].split(".definition=>")[0]
        write = admit.index("tryApplyKnownTableCompareAndReplaceTxn(")
        for check in (
            "topology_protocol.index_command_fence_version",
            "value.reserve(",
            "validateKnownRelationReplacementTxn(",
        ):
            self.assertIn(check, admit[:write])
        worker = (src / "api/relational_retirement_worker.zig").read_text()
        self.assertIn("selectedGenerations(", function_flow(worker, "beginInternal"))
        pages = function_flow(worker, "runPageAttempt")
        self.assertLess(
            pages.index("requireSelectedGenerations("), pages.index("trycommit(")
        )
        owner = (src / "api/kernel_owner_source.zig").read_text()
        page = function_flow(owner, "advanceNativeRetirementPage")
        for check in (
            "native_maintenance.requireAuthority(input)",
            "request.requireCurrent(",
            "RetirementPage.requireBoot(",
            "pin.fromBinding(proof.initialized)",
        ):
            self.assertIn(check, page)
        self.assertLess(page.rindex("page.recheck("), page.index("returnresult;"))
        self.assertNotIn("sql_relation_owner_minter", page)

    def test_dependency_reports_confirm_row_visibility_after_polling(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        release = function_flow(server, "releaseArtifactReport")
        check = release.index("self.sourceDocumentVisibleToIdentity(")
        self.assertIn("errdeferowned.deinit(alloc);", release[:check])
        self.assertIn("request.ensureActive()", release[:check])
        self.assertIn(
            "request.ensureActive()",
            release[check : release.index("returnowned;", check)],
        )
        # Freshness timeouts disclose source names just like a successful report.
        for name, count in (
            ("handlePublicArtifactDependencies", 3),
            ("handlePublicDependencyImpact", 1),
        ):
            with self.subTest(name=name):
                flow = function_flow(server, name)
                self.assertEqual(flow.count("returnself.releaseArtifactReport("), count)
                self.assertNotIn("return.{.status=200,", flow)
                self.assertNotIn("return.{.status=409,", flow)

        http = (ROOT / "antfly/src/api/httpx_handler.zig").read_text()
        for name in ("getDocumentArtifactManifest", "listDocumentArtifactManifests"):
            with self.subTest(name=name):
                flow = function_flow(http, name)
                read = flow.index("public_table_http.handleDocumentArtifactManifest")
                self.assertIn(
                    "tableReadContext(ctx,&authenticated_identity)", flow[:read]
                )
                self.assertIn(
                    "releaseArtifactReport(alloc,request,decoded_table_name,decoded_key,report)",
                    flow[read : flow.index("returnreleaseArtifactRead(")],
                )

    def test_maintenance_reports_require_the_original_owner_and_whole_range(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        for handler in (
            "handlePublicDocumentArtifactReprocessJob",
            "handlePublicTableRepairJob",
        ):
            with self.subTest(handler=handler):
                flow = function_flow(server, handler)
                self.assertIn("returnself.readCatalogJob(alloc,request,", flow)
                self.assertNotIn("renderCatalogJob(", flow)
                self.assertNotIn("catalogJobResponse(", flow)
        read = function_flow(server, "readCatalogJob")
        owner = read.index("job.owner_table_id")
        catalog = read.index("ProjectionCatalog.capture(", owner)
        grant = read.index("self.requireDerivedProjectionReads(", catalog)
        render = read.index("self.renderCatalogJob(", grant)
        self.assertIn("job.table_name,owner_id)", read[catalog:grant])
        self.assertIn(".maintenance", read[grant:render])
        self.assertIn(".range", read[grant:render])
        self.assertIn("bounded.ensureActive()", read[render:])
        self.assertIn("errdeferresponse.deinit(alloc)", read[render:])
        access = function_flow(server, "requireDerivedProjectionReads")
        self.assertIn("lineage.addUnscoped(a,owner.name)", access)
        self.assertLess(
            access.rindex("collectRecordedContextAudience("),
            access.rindex("requireLineageSourceReads("),
        )
        report = function_flow(server, "renderCatalogJob")
        summary = report.index("remainingRepairFailures(")
        check = report.index("requireCatalogJobOwner(", summary)
        self.assertIn("state.owner_table_id=null", report)
        self.assertLess(check, report.index("record_json.valueAlloc(alloc,state,"))

    def test_job_dispatch_carries_the_running_owners_table_id(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        binding = ".owner_table_id=running_state.owner_table_id"
        repair = function_flow(server, "runTableRepairJobPass")
        # Cancellation can pause a physical index. Check it alongside the
        # ordinary repair request, before the options for either call.
        calls = repair.split("source.repairArtifactIssuesControlled(")[1:]
        self.assertGreaterEqual(len(calls), 2)
        for call in calls:
            self.assertIn(binding, call[: call.index("},.")])
        advance = function_flow(server, "advanceDocumentArtifactReprocessJobState")
        request = advance.index(
            "constreq=db_mod.types.DocumentArtifactTableReprocessRequest{"
        )
        submit = advance.index("source.reprocessDocumentArtifactRange(", request)
        self.assertIn(binding, advance[request:submit])
        self.assertIn(
            "artifact_name,req)", advance[submit : advance.index("catch", submit)]
        )

    def test_deferred_artifact_work_keeps_the_scanned_table_identity(self):
        api = ROOT / "antfly/src/api"
        writes = (api / "table_writes.zig").read_text()
        for name in (
            "documentArtifactReprocessRequestForCursor",
            "encodeStorageKernelArtifactInvocationProbe",
        ):
            with self.subTest(name=name):
                self.assertIn(".owner_table_id=", function_flow(writes, name))
        owner = (api / "kernel_owner_source.zig").read_text()
        page = function_flow(owner, "reprocessDocumentArtifactRangeGroupLocal")
        self.assertIn(".owner_table_id=request.owner_table_id", page)
        self.assertIn("request.owner_table_id,probe)", page)
        # A replacement invalidates the whole page. Recording one missing
        # document would allow the job to continue with the next key.
        mismatch = "owner_table_id!=nullanderr==error.DocIdentityNamespaceMismatch"
        detached = page.index("request." + mismatch + ")returnerror.NotFound")
        self.assertLess(
            detached, page.index("appendReplayFailure(alloc,&failures,key,")
        )
        probe = function_flow(owner, "awaitInvocationReplay")
        self.assertIn(
            "encodeStorageKernelArtifactInvocationProbe(alloc,artifact_name,owner_table_id,probe)",
            probe,
        )
        self.assertLess(
            probe.index(mismatch + "))returnerr"),
            probe.index("returnerror.RaftBatchWriteOutcomeUnknown"),
        )
        replay = function_flow(owner, "replayArtifactDocument")
        self.assertIn("replay.extractionProbe(", replay)
        self.assertIn("replay.owner_table_id,pending)", replay)
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        for name in (
            "reprocessArtifactPage",
            "repairArtifactIssuesWithRequestOptionsInternal",
            "submitExtractionReplayInternal",
        ):
            with self.subTest(name=name):
                check = function_flow(db, name)
                self.assertIn("requireArtifactTableOwner(", check)
                self.assertIn(
                    ".owner_table_id,self.core.identity_namespace.table_id)", check
                )

    def test_manifest_reads_inherit_declared_and_retained_producer_permissions(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        gate = server.split("const ManifestAdmission = struct", 1)[1]
        capture = function_flow(gate, "capture")
        self.assertIn("admission.owner_id=fence.table_id", capture)
        visibility = function_flow(gate, "visibility")
        catalog = visibility.index("ProjectionCatalog.capture(")
        mask = visibility.index(".derivedReadMask(", catalog)
        self.assertIn("self.table,id)", visibility[catalog:mask])
        self.assertIn(
            "self.requireDerivedProjectionReads(",
            function_flow(server, "derivedReadMask"),
        )
        self.assertIn("self.visibility(", function_flow(gate, "filterList"))
        for name, read, authorize, result in (
            (
                "executePublicDocumentArtifactManifest",
                ".documentArtifactManifestControlled(",
                "access.visibility(",
                "manifest",
            ),
            (
                "executePublicDocumentArtifactManifests",
                ".documentArtifactManifestsControlled(",
                "access.filterList(",
                "list",
            ),
        ):
            with self.subTest(name=name):
                flow = function_flow(server, name)
                load = flow.index(read, flow.index("ManifestAdmission.capture("))
                check = flow.index(authorize, load)
                for control in ("deadline_ns", "deadline_io", "cancellation"):
                    self.assertIn(f"access.request.{control}", flow[load:check])
                self.assertIn(f"errdefer{result}.deinit(alloc);", flow[load:check])
                self.assertLess(check, flow.index(f"return{result};"))

    def test_filtered_lookup_requires_owner_acknowledgement(self):
        api = ROOT / "antfly/src/api"
        public = function_flow(
            (api / "http_server.zig").read_text(), "lookupVisibleDocument"
        )
        self.assertIn(
            "options.credential_filter_json=filterorelse",
            public[
                public.index("resolveEffectiveRowFilterJson(") : public.index(
                    "lookupWithReadinessRetry("
                )
            ],
        )
        remote = function_flow(
            (api / "table_reads.zig").read_text(), "lookupRemoteWithFence"
        )
        self.assertIn(".credential_filter_json=opts.credential_filter_json,", remote)
        client = function_flow(
            (api / "http_client.zig").read_text(), "fetchGroupLookupWithOptions"
        )
        self.assertIn("DocumentReadRequest.encodeWithFilter(", client)
        self.assertIn(
            "if(options.credential_filter_json.len!=0and!db_mod.types.supportsCredentialFilter(options))returnerror.InvalidArgument;",
            client,
        )
        self.assertIn(
            'if(options.credential_filter_json.len!=0and!std.mem.eql(u8,resp.header("X-Antfly-Credential-Filter-Applied")orelse"","1"))returnerror.InvalidResponse;',
            client[: client.index("constversion=for(resp.headers)")],
        )
        owner = function_flow(
            (api / "httpx_handler.zig").read_text(), "internalGroupLookupKey"
        )
        dispatch = owner.index("self.internalGroupOperations().lookup(")
        self.assertIn(
            "if(credential_filter.len!=0and(lookup_options.seed_plan_bodyor!db_mod.types.supportsCredentialFilter(lookup_options.opts)))",
            owner[:dispatch],
        )
        self.assertIn(
            "lookup_options.opts.credential_filter_json=credential_filter;",
            owner[:dispatch],
        )
        self.assertIn(
            'if(credential_filter.len!=0)tryctx.setHeader("X-Antfly-Credential-Filter-Applied","1");',
            owner[dispatch:],
        )

    def test_lookup_checks_logical_row_before_column_and_artifact_projection(self):
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        lookup = function_flow(db[db.index("    pub fn lookup(self: *DB,") :], "lookup")
        self.assertIn(
            "if(opts.credential_filter_json.len!=0and!types.supportsCredentialFilter(opts))returnerror.UnsupportedCredentialFilter;",
            lookup[: lookup.index("opts.relational_topology_json")],
        )
        self.assertIn(
            "if(special.any()oropts.credential_filter_json.len!=0)returnself.lookupVersionedSnapshot(alloc,key,opts,&probe);",
            lookup,
        )
        flow = function_flow(db, "lookupPrimarySnapshotWithPreparedProjection")
        check = flow.index(
            "if(!trydb_query_graph.storedDocMatchesPatternFilter(alloc,key,logical_document,opts.credential_filter_json))returnnull;"
        )
        self.assertIn("constfiltered=opts.credential_filter_json.len!=0;", flow[:check])
        self.assertIn(
            "ordinal_row!=nulland(filteredordirect_fields==null)", flow[:check]
        )
        for projection in (
            "projectWithOutputPolicy(",
            "projectLookupStoredBytesWithPlanAndOutput(",
        ):
            self.assertLess(check, flow.index(projection))
        self.assertIn(".read_txn=probe", flow[check:])

    def test_composed_queries_revalidate_all_workers_and_saved_source(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("fn handleAdmittedPublicGlobalMultiQueryWithCancellation(")
        end = source.index("fn publicQueryOperationErrorResponseWithRetryHint(", start)
        flow = "".join(t.value for t in tokens(source[start:end]))
        execute = flow.index("varresult=composed.execute(")
        self.assertIn(".buffered_reads=&lane.reads,", flow[:execute])
        self.assertIn("trylane.reads.record(identity,binding.physical,", flow[:execute])
        self.assertIn("lane.revision=resolver.revision;", flow[:execute])
        begin = flow.index("tryReadRelease.init(coordinator.identity)")
        loop = flow.index(
            "for(coordinator.lanes[0..coordinator.lane_count])|lane|", begin
        )
        finish = flow.index("tryrelease.confirm(request);", loop)
        self.assertIn(
            "lane.reads.revalidateAt(coordinator.server,&release,request,lane.revision)",
            flow[loop:finish],
        )
        self.assertIn(
            "if(saved)|name|tryrelease.check(coordinator.server.alloc,name,request,.bound);",
            flow[loop:finish],
        )
        handoff = flow.index("runner.revalidate(saved_source,request)", execute)
        self.assertIn("result.deinit(self.alloc);", flow[handoff:])
        self.assertEqual(flow[handoff:].count("returnresult;"), 1)

    def test_release_snapshot_is_fenced_after_catalog_work(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("const ReadRelease = struct")
        end = source.index("const LiveRootRead = struct", start)
        flow = "".join(t.value for t in tokens(source[start:end]))
        revision = flow.index("manager.authorization_revision.load(.acquire)")
        snapshot = flow.index("manager.delegatedCredentialSnapshot(")
        self.assertLess(revision, snapshot)
        self.assertIn("tryauthorizeSnapshotRead(a,caller,name,current)", flow)
        self.assertIn("trymanager.confirmReadRevision(self.revision,", flow)

    def test_owner_failures_and_empty_pages_are_checked_before_retry_and_delivery(self):
        source = (ROOT / "antfly/src/api/table_reads.zig").read_text()
        body = function_flow(source, "runDistributedQuery")
        self.assertIn("constretained=req.native_query_cut!=null;", body)
        self.assertIn("constdelivery=if(retained)nullelseDelivery.forQuery(", body)
        self.assertIn("returnbinding.view.joined_snapshot!=null;", body)
        self.assertIn("ctx.admit(gate)catch|err|{ctx.failure=err;returnfalse;}", body)
        self.assertIn(
            ".grant=>tryquery_authorization.checkCoordinator(ctx.request)", body
        )
        self.assertIn(
            ".retained_policy=>requireLiveStatementPolicy(ctx.allocator,ctx.reader.catalog,"
            "ctx.table_name,ctx.request.*)catch|err|returnquery_authorization.coordinatorFailure(ctx.request,err)",
            body,
        )
        attempt = body.index("ctx.page=ctx.reader.queryAttempt(")
        denial = body.index(
            "ctx.failure=err;if(query_authorization.permissionFailure(err))return.denied;",
            attempt,
        )
        page = body.index(
            "constpage=ctx.pageorelsereturn.empty;"
            "if(page.delivered_bytes==null)return.buffered;"
            "returnif(ctx.sink!=nullandpage.json.len==0).deliveredelse.invalid_delivery;",
            denial,
        )
        guard = body.index("errdeferif(adapter.page)|*owned|owned.deinit(alloc);", page)
        dispatch = body.index("returnswitch(runtime.run(&.{.ptr=&adapter,", guard)
        self.assertNotIn("orelsereturnnull", body[attempt:dispatch])
        self.assertIn(
            ".request=&timed,.policy=consistency,.sink=delivery", body[page:guard]
        )
        self.assertIn(
            ".retained=retained,.check=Adapter.check,.execute=Adapter.execute,.pinned=Adapter.pinned,",
            body[dispatch:],
        )
        self.assertIn(
            ".ready=>adapter.page,.failed=>adapter.failureorelse", body[dispatch:]
        )

        # A synchronous sink has already consumed its grant. Empty and buffered
        # replies must pass the release gate, including after a topology retry.
        coordinator = (ROOT / "antfly-embedded/src/query/coordinator.zig").read_text()
        run = function_flow(coordinator, "run")
        execute = run.index(
            "if(!req.check(req.ptr,if(attempt==0).deadlineelse.grant))return.failed;"
            "constreply=req.execute(req.ptr,attempt);"
        )
        release = run.index(
            ".empty,.buffered=>{"
            "if(req.retainedandreply==.bufferedand!req.check(req.ptr,.retained_policy))return.failed;"
            "returnif(req.check(req.ptr,.grant)).readyelse.failed;}",
            execute,
        )
        retry = run.index(
            "if(!req.check(req.ptr,.grant)orreq.pinned(req.ptr))return.failed;", release
        )
        self.assertIn(".denied=>return.failed,", run[execute:retry])
        self.assertIn(".delivered=>return.ready,", run[execute:retry])
        self.assertIn(".invalid_delivery=>return.invalid_delivery,", run[execute:retry])
        self.assertLess(retry, run.index("constexhausted:contract.Outcome="))

    def test_standby_query_handoff_checks_the_same_tenure_at_every_sink(self):
        source = (ROOT / "antfly/src/api/table_reads.zig").read_text()
        start = source.index("const ProvisionedTableReadSource = struct")
        provisioned = source[start:]
        dispatch = function_flow(provisioned, "queryWithDelivery")
        admit = dispatch.index("trygate.admitDelivery(consistency)")
        wrap = dispatch.index("handoff.wrap(requested_delivery)", admit)
        finish = dispatch.index("returnhandoff.finish(alloc,response)", wrap)
        self.assertEqual(dispatch[wrap:finish].count("req,consistency,sink)"), 2)
        scope = provisioned[provisioned.index("const ReadHandoff = struct") :]
        install = function_flow(scope, "wrap")
        self.assertIn("self.target=sink;", install)
        self.assertIn(
            "sink.authorization=Delivery.Authorization.init(self,check)", install
        )
        self.assertIn(
            "tryparent.revalidate();tryself.admission.validate();",
            function_flow(scope, "check"),
        )
        self.assertIn(
            "tryself.admission.validate();return&self.target;",
            function_flow(scope, "admitted"),
        )
        for name, binding, target in (
            ("start", "sink.start_fn=start;", "start"),
            ("write", "sink.write_fn=write;", "write"),
            ("rows", "sink.typed_result=.{.ptr=self,.consume=rows}", "typed_result"),
            (
                "graph",
                "sink.native_graph_result=.{.ptr=self,.consume=graph}",
                "native_graph_result",
            ),
        ):
            self.assertIn(binding, install)
            self.assertIn(
                "consttarget=tryadmitted(raw);returntarget." + target,
                function_flow(scope, name),
            )

    def test_query_delivery_rechecks_activity_after_grants_and_between_writes(self):
        api = ROOT / "antfly-embedded/src/api"
        contract = (api / "query_contract.zig").read_text()
        validation = function_flow(contract, "validateHandoff")
        owner = validation.index("tryowner.validate();")
        sink = validation.index("tryauth.revalidate();", owner)
        grant = validation.index(".checkCoordinator(req);", sink)
        self.assertIn(
            "if(validation!=nullordelivery!=null)trycheckResponseActivity(req.*);",
            validation[grant:],
        )
        native = function_flow(contract, "encodeValidatedQueryResponses")
        gate = "tryvalidateHandoff(&req,validation,delivery);"
        self.assertIn(gate + "trytarget.deliver(result.graph_results)", native)
        self.assertIn(gate + "target.deliver(.{.result=query_results[0]", native)
        wire = function_flow(contract, "encodeColumnWire")
        start = wire.index(gate + "trysink.start(plan.length);")
        emit = wire.index("plan.emit(&output.writer,req)", start)
        self.assertIn(
            ".progress=.{.ptr=&plan,.check=ColumnWirePlan.checkpoint}",
            wire[start:emit],
        )
        plan = contract[contract.index("const ColumnWirePlan = struct") :]
        checkpoint = function_flow(plan, "checkpoint")
        self.assertIn("trycheckResponseActivity(self.req);", checkpoint)
        self.assertNotIn("checkCoordinator(", checkpoint)
        writer = (api / "query_response.zig").read_text()
        send = function_flow(writer, "send")
        check = send.index("if(self.progress)|guard|guard.validate()catch")
        write = send.index("self.sink.write(bytes)")
        self.assertIn("self.failure=err;returnerror.WriteFailed;", send[check:write])
        drain = function_flow(writer, "drain")
        self.assertNotIn("sink.write(", drain)
        for data in ("w.buffered()", "bytes", "pattern"):
            self.assertIn(f"tryself.send({data});", drain)

    def test_filter_and_ranked_producers_follow_the_physical_read(self):
        scope = (ROOT / "antfly/src/api/context_index_access.zig").read_text()
        self.assertIn(
            "selectForStatementAlloc(a,indexes_json,request,false)",
            function_flow(scope, "selectAlloc"),
        )
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        self.assertIn(
            "scope.selectForStatementAlloc(a,table.indexes_json,query.*,tables_api.hasDocumentStatementOwner(&table))",
            function_flow(server, "requireContextIndexQueryRead"),
        )
        selection = function_flow(scope, "selectForStatementAlloc")
        self.assertIn("tables_api.liveDocumentStatement(active,request)", selection)
        self.assertIn("activeandtables_api.graphIdentityOnly(request)", selection)
        self.assertIn(
            "trycollectFilterTextIndex(a,&membership,request,catalog)", selection
        )
        self.assertIn(
            "control.readsRankedRootText(control.directSingleVectorRequest(request)orelserequest)",
            selection,
        )
        self.assertIn(
            "!membership.contains(name)and!usesIndex(request,name,config,ranked_text)",
            selection,
        )
        producers = function_flow(scope, "usesIndex")
        self.assertLess(
            producers.index("request.full_text_queries"),
            producers.index("if(!ranked_text)"),
        )
        consumers = function_flow(
            (ROOT / "antfly-embedded/src/storage/db/privacy_read.zig").read_text(),
            "requestedConsumers",
        )
        self.assertIn("control.directSingleVectorRequest(input)orelseinput", consumers)
        self.assertIn("control.readsRankedRootText(req)", consumers)

    def test_upstream_index_producers_reach_recorded_audience_checks(self):
        api = ROOT / "antfly/src/api"
        scope = (api / "context_index_access.zig").read_text()
        walk = function_flow(scope, "producerScopeAlloc")
        self.assertIn("trywalk.pushGraph(target,source.graph.graph_index)", walk)
        self.assertIn("trywalk.pushRanked(target,source.search)", walk)
        selection = function_flow(scope, "selectForStatementAlloc")
        self.assertIn("selected_inputs:IndexInputs=", selection)
        self.assertIn("tryselected_inputs.collect(a,name,config)", selection)
        inputs = function_flow(
            scope.split("const IndexInputs = struct", 1)[1], "collect"
        )
        self.assertIn("aliases.usesDefaultTextSources(config)", inputs)
        self.assertIn("tryaliases.addDefaultTextSources(a,self.catalog,names)", inputs)
        # Query authorization must inherit future changes to default text
        # routing, including producers synthesized from inline chunkers.
        aliases = (ROOT / "antfly-embedded/src/api/index_aliases.zig").read_text()
        self.assertIn(
            "usesDefaultTextSources(entry.config)",
            function_flow(aliases, "defaultTextConsumer"),
        )
        for operation in ("addDefaultTextSources", "validateDefaultTextMutation"):
            self.assertIn("tryactive.visitCatalog(", function_flow(aliases, operation))
        for name in ("pushGraph", "pushRanked"):
            with self.subTest(name=name):
                selector = function_flow(scope, name)
                self.assertIn("tryself.indexCatalog(table)", selector)
                self.assertIn("selected:IndexInputs=", selector)
                self.assertIn("tryselected.collect(", selector)
                self.assertIn("tryself.push(table.table_id,name)", selector)

        # A new delivery path must account for upstream publications even
        # when their producers have left the live enrichment declarations.
        server = (api / "http_server.zig").read_text()
        consumers = {
            "requireContextIndexQueryRead": "for(producers.upstream)",
            "requireDerivedProjectionReads": "for(producers.upstream)",
            "addArtifactProducerAudience": "tryupstream_sets.appendSlice(a,producers.upstream)",
        }
        self.assertEqual(server.count(".producerScopeAlloc("), len(consumers))
        for name, upstream in consumers.items():
            with self.subTest(name=name):
                flow = function_flow(server, name)
                start = flow.index(upstream, flow.index(".producerScopeAlloc("))
                check = flow.index("tryself.collectRecordedContextAudience(", start)
                self.assertIn("upstream.table,upstream.artifacts,", flow[check:])

    def test_ranked_and_graph_inputs_share_publication_audience(self):
        source = (
            ROOT / "antfly-embedded/src/storage/db/enrichment/context_resolution.zig"
        ).read_text()

        ts = tokens(source)
        pairs = delimiter_pairs(ts)
        values = [t.value for t in ts]

        def function(name):
            start = next(
                i
                for i, value in enumerate(values)
                if value == "fn" and values[i + 1] == name
            )
            body = values.index("{", pairs[start + 2] + 1)
            return "".join(values[body + 1 : pairs[body]])

        policy = function("negotiateAudience")
        self.assertIn("if(source.graph.include_generated)eligible=false;", policy)
        self.assertIn("if(bound.unsatisfiable)eligible=false;", policy)
        self.assertIn("rankedandeligibleandreader.artifact_inputs_fn!=null", policy)
        self.assertIn("attest=activeandcandidate;", policy)

        flow = function("resolveAlloc")
        self.assertEqual(flow.count("negotiateAudience("), 1)
        decision = flow.index(
            "constattest_ranked=trynegotiateAudience(a,&reader,bindings);"
        )
        graph = flow.index("tryresolveGraph(&work,reader,bound,&tuples)", decision)
        self.assertIn(
            ".audience=&audience,.capture_row_images=capture_row_images", flow[:graph]
        )
        # Empty traversals still depend on intermediate nodes and edges.
        members = flow.index("for(members)", graph)
        self.assertIn(
            "if(source.kind==.graphandattest_ranked)tryaudience.includeCorpus(a,table_identity);",
            flow[graph:members],
        )
        search = flow.index("tryresolveSearch(", decision)
        self.assertIn(
            "tryresolveSearch(&work,reader,bound,attest_ranked)", flow[search:members]
        )
        self.assertIn("store.incomplete_inherited_audience", flow[search:])

        ranked = function("resolveSearch")
        self.assertIn("constaudience=work.audience;", ranked)
        generated = ranked[
            ranked.index(
                "if(attestandpage.ranked_producer_audience!=null)"
            ) : ranked.index("elseif(attestandpage.ranked_primary_table_id")
        ]
        self.assertIn(
            "page.ranked_primary_table_id!=nullorproof.corpus==0orproof.sources.len==0orstore.parseServerTableIdentity(identity)!=proof.corpus",
            generated,
        )
        self.assertIn("tryaudience.includeCorpus(work.keep,identity);", generated)
        self.assertIn("for(proof.sources)|id|", generated)
        self.assertIn(
            "tryaudience.includeCorpus(work.keep,store.formatServerTableIdentity(&buf,id));",
            generated,
        )
        self.assertIn(
            "if(attestandpage.ranked_primary_table_id!=nulland"
            "page.ranked_primary_table_id.?!=0and"
            "store.parseServerTableIdentity(identity)==page.ranked_primary_table_id)"
            "{tryaudience.includeCorpus(work.keep,identity);}else{audience.complete=false;}",
            ranked[: ranked.index("for(page.rows")],
        )
        corpus = function("includeCorpus")
        self.assertIn("self.rows_complete=false;", corpus)
        self.assertIn(
            "if(store.parseServerTableIdentity(identity)==null)"
            "{self.complete=false;return;}",
            corpus,
        )
        self.assertIn("tryself.identities.put(", corpus)

    def test_statement_reader_requirement_precedes_all_context_effect_writes(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        commands = (db / "enrichment/context_dependency_command.zig").read_text()
        primary = (db / "primary_effect.zig").read_text()
        classify = function_flow(commands, "effectEvidence")
        self.assertIn("store.intentEvidence(", classify)
        self.assertIn("store.statementPublicationEffect(", classify)
        self.assertIn(
            "self.carries_statement_audience",
            function_flow(commands, "requiresExactReplay"),
        )
        for function in ("commandAlloc", "applyTxn"):
            with self.subTest(function=function):
                # A deleted audience key carries the same reader requirement
                # as a newly published one.
                body = function_flow(commands, function)
                self.assertRegex(body, r"effectEvidence\(a,[^,()]+,null\)")
                self.assertRegex(body, r"effectEvidence\(a,[^,()]+,(?!null\))")
                self.assertIn("evidence.statement_audience", body)
        for function, check, write in (
            (
                "applyTxn",
                "evidence.statement_audience!=command.carries_statement_audience",
                "effect.apply(txn)",
            ),
            (
                "applyCommittedEffects",
                "!allowed.statement_audienceandevidence.statement_audience",
                "item.apply(txn)",
            ),
        ):
            with self.subTest(function=function):
                body = function_flow(commands, function)
                self.assertLess(body.index("effectEvidence("), body.index(check))
                self.assertLess(body.index(check), body.index(write))
        reader = function_flow(primary, "needsStatementReader")
        self.assertIn("store.statementPublicationEffect(", reader)
        self.assertIn("store.statementAudienceKey(", reader)
        for function in ("encodeWithCoverageAlloc", "decode"):
            self.assertIn("tryneedsStatementReader(", function_flow(primary, function))

    def test_statement_audience_survives_empty_results_and_buffered_delivery(self):
        api = ROOT / "antfly/src/api"
        db = ROOT / "antfly-embedded/src/storage/db"
        server = (api / "http_server.zig").read_text()
        resolution = (db / "enrichment/context_resolution.zig").read_text()
        store = (db / "enrichment/context_dependency_store.zig").read_text()
        search = function_flow(resolution, "resolveSearch")
        checked = search.index(".checkStatementPage(")
        marker = search.index("if(page.statement_audience)|id|", checked)
        self.assertIn("audience.rows_complete=false;", search[checked:marker])
        self.assertIn("audience.includeCorpus(", search[marker:])
        self.assertIn("tryaudience.identities.put(", search[marker:])
        self.assertIn("elseaudience.complete=false;", search[marker:])
        publish = function_flow(store, "planPublicationAudience")
        self.assertEqual(publish.count("tryplanPublicationSource("), 2)
        self.assertIn(
            "trycoveredPublicationIdentityAlloc(",
            function_flow(store, "planPublicationSource"),
        )
        recorded = function_flow(server, "collectRecordedContextAudience")
        self.assertIn("ledger.publicationTableIdentity(id)", recorded)
        self.assertIn("lineage.statements.needs_admin=true;", recorded)
        self.assertIn("lineage.addAudience(a,raw)", recorded)
        index = function_flow(server, "requireContextIndexQueryRead")
        self.assertLess(
            index.index("read.statements=trylineage.statementReads(a);"),
            index.index("trybatch.recordArtifact(read)"),
        )
        self.assertIn(
            "tryself.statements.merge(self.arena,&read.statements)",
            function_flow(server, "recordArtifact"),
        )
        self.assertIn(
            "tryself.statements.check(",
            function_flow(server, "checkProducers"),
        )
        mixed = function_flow(server, "statementReads")
        self.assertIn("reads.tables.count()!=self.sources.count()", mixed)
        lineage = function_flow(server, "requireLineageSourceReadsAt")
        self.assertLess(
            lineage.index("trylineage.statementReads(a)"),
            lineage.index("trystatements.check("),
        )
        self.assertIn(
            "lineage.statements.tables.count()!=0and!source.policy_inactive",
            function_flow(server, "logicalNames"),
        )
        self.assertIn(
            "self.requireLineageSourceReadsAt(", function_flow(server, "canReadLineage")
        )
        projection = function_flow(server, "filterPublicLookupArtifactProjection")
        self.assertIn("self.filterPointStatements(", projection)
        point = function_flow(server, "filterPointStatements")
        self.assertLess(
            point.index("PointStatementReads.capture("),
            point.index("self.canReadLineage("),
        )
        self.assertLess(
            point.index("self.canReadLineage("), point.index("batch.release.confirm(")
        )
        bindings = function_flow(
            server[server.index("const PointStatementReads = struct") :], "capture"
        )
        self.assertIn(".include_storage_bindings=true", bindings)
        self.assertIn(".expected_revision=revision", bindings)
        self.assertIn("tryresolved.validateAuthority(a,lookup);", bindings)
        self.assertIn(
            "tryrequest.checkCatalogIncarnation(resolved.source_epoch);", bindings
        )
        self.assertIn("server.source.systemCatalog(", bindings)
        self.assertIn("first.eql(resolved.source_epoch", bindings)
        self.assertIn("consttable=bindingorelsecontinue;", bindings)
        self.assertIn(
            "constcurrent=source.table_idorelsereturnerror.CatalogGenerationChanged;",
            function_flow(
                server[server.index("const PointStatementReads = struct") :],
                "logicalNames",
            ),
        )
        release = function_flow(
            server[server.index("const StatementReads = struct") :], "check"
        )
        self.assertIn(".verifyContextFootprintAt(", release)
        self.assertIn("self.tables.keyIterator()", release)
        self.assertIn("if(!source.policy_inactive)returnerror.Forbidden;", release)
        self.assertIn(
            "if(!tryserver.nativeRowPolicyInactive(id.*,request))returnerror.Forbidden;",
            release,
        )
        self.assertIn(".include_storage_policy_status=true", bindings)
        self.assertIn("policy_context.row_policy_install_authority=true", bindings)
        self.assertIn(".storage_definition_ids=batch.graph_definitions.ids(", bindings)
        self.assertLess(
            bindings.index("tryresolved.validateAuthority(a,lookup);"),
            bindings.index("source.policy_inactive="),
        )
        policy = function_flow(server, "nativeRowPolicyInactive")
        self.assertIn(".policy_publication_status=table_id", policy)
        self.assertIn("StoragePolicyStatus.observe(table_id,publication.value)", policy)

    def test_statement_point_policy_uses_the_authorized_reverse_binding(self):
        domain = (ROOT / "antfly-embedded/src/system_catalog/domain.zig").read_text()
        observation = function_flow(
            domain[domain.index("pub const StoragePolicyStatus = struct") :], "observe"
        )
        self.assertIn("stamp.table_id!=table_id", observation)
        self.assertIn("trystamp.servingAuthority()==null", observation)
        checked = function_flow(
            domain[domain.index("pub const ResolvedMany = struct") :],
            "validateAuthority",
        )
        self.assertIn(
            "self.storage_policy_status.len!=self.storage_tables.len", checked
        )
        self.assertIn("observed.?.table_id!=table.table_id", checked)
        self.assertIn("definition.table_id!=table.table_id", checked)
        store = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        entry = function_flow(store, "resolveSystemCatalogIdentitiesWithContext")
        self.assertIn(
            "self.resolveSystemCatalogIdentitiesWithCapture(alloc,group_id,request,context,.{})",
            entry,
        )
        handoff = function_flow(store, "resolveSystemCatalogIdentitiesWithCapture")
        self.assertLess(
            handoff.index(
                "self.captureCatalogIdentities(group_id,request,captured.beforePin(context))"
            ),
            handoff.index("returnread.resolve(alloc)"),
        )
        capture = function_flow(store, "captureCatalogIdentities")
        self.assertLess(
            capture.index(
                "!context.row_policy_install_authority)returnerror.Forbidden"
            ),
            capture.index("self.beginObservedCatalogReadTxn("),
        )
        txn = function_flow(store, "beginObservedCatalogReadTxn")
        self.assertLess(
            txn.index("self.ensureQueryCatalogIndexesLocked("),
            txn.index("self.store.beginReadTxn()"),
        )
        # Policy stamps and the table identities must come from the same cut,
        # even after the captured callback has released the durability barrier.
        bundle = store.split("pub const CatalogIdentities = struct", 1)[1]
        self.assertIn(
            "read.store.resolveCatalogIdentitiesTxn(alloc,read.group_id,read.request,read.context,&read.txn)",
            function_flow(bundle, "resolve"),
        )
        lookup = function_flow(store, "resolveCatalogIdentitiesTxn")
        self.assertIn(
            "self.policyStampStateTxn(alloc,txn,group_id,table.table_id)", lookup
        )
        self.assertIn("StoragePolicyStatus.observe(table.table_id,stamp)", lookup)
        self.assertIn(".storage_policy_status=statuses", lookup)

    def test_ranked_context_producers_require_covered_source_identities(self):
        host = (ROOT / "antfly/src/api/context_host.zig").read_text()
        dispatch = function_flow(host, "callWithCancellation")
        alias = dispatch.index("trybindPrivateAliases(")
        admit = dispatch.index("tryadmitPrivateSearch(")
        query = dispatch.index("read.reads.query(")
        self.assertLess(alias, admit)
        self.assertLess(admit, query)
        selectors = function_flow(host, "requireTableSelectors")
        self.assertIn("ctx.sqlRequestValue(", selectors)
        self.assertIn("ctx.cypherRequestValue(", selectors)
        self.assertIn("returnerror.Forbidden;", selectors)
        identities = function_flow(host, "coveredSources")
        self.assertIn("store.coveredPublicationIdentityAlloc(", identities)
        producer = function_flow(host, "rankedProducer")
        self.assertIn("tryrequireTableSelectors(", producer)
        self.assertIn(".allowed_source_ids=trycoveredSources(", producer)
        binding = function_flow(host, "bindRankedText")
        self.assertIn("req.recorded_context_audience=bound.audience", binding)
        self.assertIn("req.index_alias_fences=", binding)
        # The optional exact proof cannot gate admission for broader shapes.
        admission = function_flow(host, "admitPrivateSearch")
        self.assertIn("trybindRankedText(", admission)
        self.assertIn("tryaccess.producerScopeAlloc(", admission)
        self.assertIn("producers.owner_artifacts", admission)
        self.assertIn("for(producers.upstream)", admission)
        self.assertEqual(admission.count("tryrequirePrivateProducers("), 2)
        self.assertIn("req.recorded_context_audience=.{", admission)
        self.assertIn(".allowed_source_ids=trycoveredSources(", admission)
        self.assertIn(
            "tryrequireTableSelectors(", function_flow(host, "requirePrivateProducers")
        )

    def test_statement_producers_share_read_policy_and_confirm_before_delivery(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        start = server.index("fn executeContextStatement(")
        end = server.index("\n    }", start)
        flow = "".join(t.value for t in tokens(server[start:end]))
        revision = flow.index("authorization_revision.load(.acquire)")
        grant = flow.index("tryauthorizer.verifySignature(", revision)
        admit = flow.index("tryProducerRead.init(self.alloc,manager,revision,", grant)
        capture = flow.index("trysource.capture(a,self,read.context())", admit)
        epoch = flow.index("read.incarnation=epoch;", capture)
        capture = flow.index("constcontext=read.context();", epoch)
        rights = flow.index(
            "tryself.authorizedReadFilter(a,context,admitted.logical)", capture
        )
        enrolled = flow.index("trysource.requireDeclaration(", rights)
        dispatch = flow.index("switch(kind)", enrolled)
        hydrate = flow.index("trysource.authorizeMembers(", dispatch)
        encoded = flow.index("tryaudience.encode(alloc)", hydrate)
        generated = flow.index("trysource.authorizeArtifacts(", encoded)
        self.assertIn("executeForContext(", flow[dispatch:hydrate])
        self.assertIn("&audience.sql_table_id", flow[dispatch:hydrate])
        current = flow.index(
            "tryadmitted.confirm(trysource.capture(a,self,context))", generated
        )
        release = flow.index("tryread.confirm();", current)
        self.assertIn("&read.identity,context,", flow[dispatch:release])
        self.assertIn(
            "executeContextSqlRead(self,scratch,&read,", flow[dispatch:release]
        )
        self.assertIn("std.crypto.secureZero(u8,result);", flow[dispatch:release])
        self.assertIn("trysources.sqlResultKeysAlloc", flow[dispatch:hydrate])
        self.assertIn("trysources.cypherResultKeysAlloc", flow[dispatch:hydrate])
        self.assertNotIn("returnresult;", flow)
        self.assertEqual(flow.count("StatementSource.copyMembers("), 1)
        self.assertIn(
            "return.{.members=tryStatementSource.copyMembers(alloc,members),.audience=encoded};",
            flow[release:],
        )

        membership = function_flow(server, "authorizeMembers")
        load = membership.index("trysource.hydrateDocuments(")
        check = membership.index("!trypredicate.matchesStored(scratch,key,image)", load)
        membership.index(".source_digest=@import(", check)
        membership.index("sourceRowDigest(image)", check)

        start = server.index("const ProducerRead = struct")
        end = server.index("\n    };", start)
        policy = "".join(t.value for t in tokens(server[start:end]))
        self.assertIn("tryusers.producerReadSnapshot(revision,principal)", policy)
        self.assertIn(".row_policy_credential=&self.identity", policy)
        self.assertIn(".forbid_managed_field_decryption=true", policy)
        self.assertIn(".allows=allowsRead", policy)
        self.assertIn(".allows=denyWrite", policy)
        self.assertIn("confirmReadRevision(self.revision,", policy)
        handler = (api / "httpx_handler.zig").read_text()
        start = handler.index("fn executeContextSqlRead(")
        end = handler.index("\n    }", start)
        sql = "".join(t.value for t in tokens(handler[start:end]))
        self.assertIn("constcontext=read.context();", sql)
        self.assertIn(".identity=identity,.context=context,", sql)

    def test_statement_issuer_releases_only_approved_generated_inputs(self):
        server = (ROOT / "antfly/src/api/http_server.zig").read_text()
        seal = function_flow(server, "sealContextStatements")
        binding = seal.index("parts.projection.?.source=tryhost.identityAlloc(")
        sign = seal.index("parts.payloadAlloc(", binding)
        seal.index("tryprojection.attach(a,&grant)", sign)
        enrollment = function_flow(server, "requireDeclaration")
        self.assertIn(
            "projection.matches(self.table_id,source.fields,source.artifact_names)",
            enrollment,
        )
        self.assertIn(
            "authenticatedandsource.artifact_names.len!=0)returnerror.Forbidden",
            enrollment,
        )
        capture = function_flow(server, "authorizeArtifacts")
        catalog = (ROOT / "antfly/src/api/table_catalog.zig").read_text()
        discover = function_flow(catalog, "routedGroupSnapshotForRead")
        self.assertIn("constbudget=catalog.requestBudget(request);", discover)
        self.assertIn(
            "takeGroupSnapshot(alloc,tryresolveReadRoute(alloc,catalog,table_name,.{.key=key},budget))",
            discover,
        )
        bounded = capture.index("constbounded=tryartifactReadBudget(context);")
        route = capture.index(
            "constroute=trytable_catalog.routedGroupSnapshotForRead("
            "tmp,server.catalogSource(),self.table,member.key,bounded)",
            bounded,
        )
        fence = capture.index(
            "constfence=route.fence()orelsereturnerror.TopologyChanged", route
        )
        owner = capture.index(
            "if(fence.table_id!=self.table_id)returnerror.CatalogGenerationChanged",
            fence,
        )
        send = capture.index(
            "tryserver.contextGroupRead(tmp,bounded,fence,self.table,", owner
        )
        approve = capture.index(
            "tryself.approvedInputs(tmp,server,bounded,admitted,evidence)", send
        )
        self.assertIn('.op="statement_artifact_inputs"', capture[send:approve])
        self.assertIn(".own_table_id=projection.source", capture[send:approve])
        self.assertIn(".key=member.key", capture[send:approve])
        self.assertIn(".source_digest=member.source_digest", capture[send:approve])
        self.assertIn(".names=projection.names", capture[send:approve])
        budget = capture.index("size>transport.max_reply_bytes", approve)
        active = capture.index("trybounded.ensureActive();", budget)
        capture.index(
            "member.statement_artifact_inputs_json=trya.dupe(u8,approved)", active
        )
        checks = function_flow(server, "approvedInputs")
        validated = checks.index("tryevidence.capture.resolved(a)")
        matched = checks.index("tryevidence.capture.statementValues(", validated)
        producer = checks.index("tryserver.canReadArtifactManifest(", matched)
        missing = checks.index(
            "if(value!=.null)returnerror.InvalidDependencyState;", producer
        )
        historical = checks.index("server.requireDerivedProjectionReads(", missing)
        audience = checks.index("tryaudience.confirm(inputs)", historical)
        issue = checks.index(
            "tryevidence.approved(tryprojection.projectValues(a,values))", audience
        )
        self.assertIn("record_json.valueAlloc(a,sidecar,", checks[issue:])
        self.assertNotIn("valueAlloc(a,evidence,", checks)

    def test_clustered_statements_route_only_to_the_bound_issuer(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        seal = function_flow(server, "sealContextStatements")
        self.assertIn("self.cfg.managed_coordinator", seal)
        self.assertIn("parts.payloadAlloc(a,owner_table_id,template,authority)", seal)
        execute = function_flow(server, "executeContextStatement")
        check = execute.index("!std.meta.eql(id,here)")
        verify = execute.index("tryauthorizer.verifySignature(", check)
        self.assertIn(
            "parts.payloadAlloc(a,owner_table_id,template.string,authority)",
            execute[check:verify],
        )
        route = function_flow(
            (ROOT / "antfly/src/data/runtime.zig").read_text(), "contextStatement"
        )
        resolve = route.index(
            "nativeOwnerDataUri(a,authority.node_id,authority.store_id"
        )
        forward = route.index("returntransport.fetch(", resolve)
        self.assertIn("randomSecure(&nonce)", route[resolve:forward])
        self.assertNotIn("catch", route[forward:])
        handler = function_flow(
            (api / "httpx_handler.zig").read_text(), "internalContextStatement"
        )
        auth = handler.index("authenticateInternalServiceRequest(")
        handler.index("transport.serve(", auth)
        transport = (api / "context_statement_transport.zig").read_text()
        serve = function_flow(transport, "serve")
        check = serve.index("!std.meta.eql(here,destination)")
        serve.index("tryreq.members(", check)
        self.assertNotIn("fetch(", serve)
        fetch = function_flow(transport, "fetch")
        self.assertIn("openMembers(a,config.secret,bytes[", fetch)
        frame = function_flow(transport, "openMembers")
        verified = frame.index("!authentic(bytes,secret,parent)")
        allocated = frame.index("a.alloc(Member,count)")
        self.assertIn("count>limit", frame[verified:allocated])
        self.assertIn("count>in.len/member_overhead", frame[verified:allocated])
        self.assertIn(".source_digest=", frame[allocated:])
        self.assertIn("in.len!=0", frame[allocated:])

    def test_statement_inputs_use_the_authorized_capture_without_a_second_lookup(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        host = (ROOT / "antfly/src/api/context_host.zig").read_text()
        body = function_flow(host, "hydrateMembers")
        mode = body.index("statement_evidence!=(member.statement_artifact_inputs_json")
        checked = body.index("sourceRowDigest(row.value)", mode)
        body.index("row.statement_artifact_inputs_json=", checked)
        wire = (db / "context_host_wire.zig").read_text()
        self.assertIn(
            '"statement_artifact_inputs"',
            function_flow(wire, "isPrivateArtifactEvidenceRead"),
        )
        limited = function_flow(wire, "checkStatementRow")
        self.assertIn("required!=(row.statement_artifact_inputs_json", limited)
        self.assertIn("!row.primary_image", limited)
        self.assertIn("sources.max_max_bytes", limited)
        resolution = (db / "enrichment/context_resolution.zig").read_text()
        page = function_flow(resolution, "resolveSearch")
        require = page.index("requiresStatementEvidence(")
        valid = page.index("checkStatementRow(", require)
        page.index("logicalRow(", valid)
        project = function_flow(resolution, "logicalRow")
        approved = project.index("wire.ApprovedStatementInputs")
        bound = project.index("audience.includeStatement(", approved)
        done = project.index("returnrow", bound)
        for reader in ("reader.artifact_inputs_fn", "reader.artifacts_fn"):
            self.assertLess(done, project.index(reader))

    def test_buffered_queries_revalidate_before_batch_delivery(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("fn handlePublicTableMultiQueryWithCancellation(")
        end = source.index("\n    }", start)
        flow = "".join(t.value for t in tokens(source[start:end]))
        record = flow.index("trybuffered.record(line_identity,table_name,line_join)")
        finish = flow.index("buffered.revalidate(self,authenticated_identity,")
        self.assertIn(".buffered_reads=&buffered", flow[:record])
        self.assertIn("tryself.reachQueryResultLifecycle(", flow[record:finish])
        self.assertIn("std.json.Stringify.value(", flow[record:finish])
        self.assertEqual(flow.count("contextual_operations.json("), 1)
        publish = flow.index("constresponse=contextual_operations.json(", finish)
        self.assertIn("ensureRequestActive(", flow[finish:publish])
        self.assertEqual(flow.count("pages.exposed=true;"), 1)
        self.assertIn("pages.exposed=true;returnresponse;", flow[publish:])
        checks = source[
            source.index("const BufferedQueryReads = struct") : source.index(
                "const DerivedRead = struct"
            )
        ]
        self.assertIn("try read.revalidateAt(release);", checks)
        self.assertIn(
            "try self.foreign.revalidateWith(server.alloc, binding.authorizer());",
            checks,
        )
        self.assertIn(
            "try release.check(server.alloc, name.*, request, .logical);", checks
        )
        self.assertIn("try release.confirm(request);", checks)
        self.assertIn("server.nativeRowPolicyInactive(id.*, request)", checks)
        self.assertIn(
            "if (resolver.buffered_reads) |batch| try batch.recordArtifact(read);",
            source,
        )

    def test_object_reads_recheck_policy_and_live_grant_around_dispatch(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("fn tryObjectTableRequestWithOptions(")
        end = source.index("pub fn handleAdmittedResolvedTableQuery", start)
        flow = "".join(t.value for t in tokens(source[start:end]))
        dispatch = flow.index("varresponse=")
        release = flow.index("deferresponse.deinit(")
        copy = flow.index("varowned:")
        self.assertIn(
            "LiveRootRead.init(&identity,table_name,context)", flow[:dispatch]
        )
        for check in (
            "tryself.nativeRowPolicyInactive(",
            "if(root)|grant|trygrant.revalidate(",
        ):
            self.assertIn(check, flow[:dispatch])
            self.assertIn(check, flow[release:copy])
        for call in ("handleIndexResource", "handle"):
            self.assertIn(f"self.object_tables.{call}(", flow[dispatch:release])
        self.assertEqual(source.count("self.object_tables.handle"), 2)

    def test_ranked_delivery_requires_every_owner_before_publication(self):
        root = ROOT / "antfly/src/api"
        routes = (root / "table_reads.zig").read_text()
        delivery = function_flow(routes, "validateStatementDelivery")
        self.assertIn(
            "for(readers)|*entry|{tryquery_authorization.checkCoordinator(&req);entry.value.validateDelivery(alloc)catch|err|returnquery_authorization.coordinatorFailure(&req,err);}",
            delivery,
        )
        self.assertTrue(
            delivery.endswith("tryquery_authorization.checkCoordinator(&req);}")
        )
        self.assertNotIn("@hasDecl", delivery)
        adapters = routes.split("const RoutedRankedPin = struct", 1)[1]
        validation = function_flow(adapters, "validateDelivery")
        self.assertIn(".local=>|read|tryread.validate(),", validation)
        self.assertIn(".remote=>|*read|tryread.validateCurrent(),", validation)
        local = function_flow(
            (ROOT / "antfly-embedded/src/storage/ranked_read.zig")
            .read_text()
            .split("const Owner = struct", 1)[1],
            "check",
        )
        self.assertIn("tryowner.pin.validateDelivery(owner.alloc);", local)
        bounded = function_flow(routes, "executeRankedCohortBounded")
        self.assertLess(
            bounded.index("executeRankedStatement("),
            bounded.index("validateStatementDelivery("),
        )
        self.assertLess(
            bounded.index("validateStatementDelivery("),
            bounded.index("out.shard_count="),
        )

    def test_query_builder_preflight_retains_producer_grants(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index(
            "pub const QueryBuilderRuntimeQueryRequestValidatorContext"
        )
        builder = source[
            start : source.index("const QueryBuilderIndexContextType", start)
        ]
        self.assertIn(
            "semantic_resolver.source_access=",
            function_flow(builder, "semanticResolver"),
        )
        for name in ("validateQueryRequest", "runtimePreflightQueryRequest"):
            flow = function_flow(builder, name)
            parse = flow.index("query_api.parsePublicQueryRequest(")
            self.assertLess(flow.index("self.semanticResolver("), parse)
            self.assertGreater(flow.index("self.authorizedPreflight("), parse)
        self.assertEqual(builder.count(".preflightQuery("), 1)
        flow = function_flow(builder, "authorizedPreflight")
        check = flow.index("self.server.requireContextIndexQueryRead(")
        execute = flow.index("self.source.preflightQuery(")
        self.assertLess(flow.index("self.applyMandatoryRowFilter("), check)
        self.assertLess(check, execute)
        self.assertIn("read.revalidate();returnerr;", flow[execute:])
        self.assertIn("read.revalidate();returnsummary;", flow[execute:])

    def test_read_waves_check_owner_denials_before_retry_or_projection(self):
        source = (ROOT / "antfly/src/api/table_reads.zig").read_text()
        start = source.index("const ReadWave = struct {")
        end = source.index("\n};", start)
        # An independent group could stop at the first connection error,
        # missing a refusal already returned by another owner.
        outside = "".join(t.value for t in tokens(source[:start] + source[end:]))
        # The eager-executor fixture implements the two IO hooks. Neither
        # owns a group. Only ReadWave may construct or dispatch one.
        for hook in ("submit", "join"):
            signature = f"fn{hook}(raw:?*anyopaque,group:*std.Io.Group,"
            self.assertEqual(outside.count(signature), 1)
            outside = outside.replace(signature, "")
        self.assertNotIn("std.Io.Group", outside)
        self.assertNotIn(".async(", outside)
        temporal = function_flow(source, "pinnedTemporalPayloads")
        offered = temporal.index("completion.offer(&wave,")
        done = temporal.index(
            "trycompletion.finish(slots,.per_slot_recovery);", offered
        )
        self.assertLess(done, temporal.index("temporalScanReason("))
        self.assertLess(done, temporal.index("transfer.acceptBytes("))
        for failure in ("AccessDenied", "Forbidden", "Unauthorized", "RowPolicyDenied"):
            self.assertIn(f"error.{failure}", function_flow(source, "checkReadWave"))
        finish = function_flow(source[start:end], "finish")
        joined = finish.index("self.group.await(")
        checked = finish.index("checkQueryDeadline(", joined)
        self.assertLess(checked, finish.index("checkReadWave(", joined))
        options = function_flow(source, "hierarchyNavigationLookupOptions")
        self.assertIn(".privacy_policy_version=req.privacy_policy_version", options)
        hydrate = function_flow(source, "hydrateDistributedGroupedUnitHits")
        self.assertIn(
            "source_options.credential_filter_json=req.authorization_filter_query_json;",
            hydrate,
        )

    def test_cypher_search_inherits_statement_and_producer_grants(self):
        api = ROOT / "antfly/src/api"
        source = (api / "http_server.zig").read_text()
        start = source.index("pub const StatementSearchReads = struct")
        prepare = function_flow(source[start:], "prepare")
        parse = prepare.index("query_api.parsePublicQueryRequestWithDeadline(")
        for setting in (
            "resolver.statement_release=",
            "resolver.source_access=",
            "resolver.catalog_resolver=",
        ):
            self.assertIn(setting, prepare[:parse])
        self.assertIn("tryserver.requireContextIndexQueryRead(", prepare[parse:])
        graph = (api / "graph_execution.zig").read_text()
        channel = graph[graph.index("pub const AuthorityChannel = struct") :]
        self.assertIn(
            "tryreads.revalidate(", function_flow(channel, "validateBoundary")
        )
        self.assertIn(
            "DerivedRelease.init(self,validateSearch)",
            function_flow(channel, "prepareSearch"),
        )
        for name in ("invoke", "invokeTyped"):
            flow = function_flow(channel, name)
            dispatch = flow.index(f").{name}(")
            planning = flow.index("tryself.prepareSearch(")
            self.assertIn("tryvalidateSearch(self)", flow[planning:dispatch])
            self.assertIn("tryvalidateSearch(self)", flow[dispatch:])
            self.assertIn("self.ownerFailure(", flow[dispatch:])

    def test_sql_owner_change_is_confined_to_an_unpublished_whole_statement(self):
        api = ROOT / "antfly/src/api"
        client = (api / "retained_read_client.zig").read_text()
        delivery = function_flow(client, "executeInPhase")
        admission = delivery.index("phase.sql_admission.rejection_deadline_ns=deadline")
        self.assertEqual(client.count("rejection_deadline_ns = deadline"), 1)
        denial = delivery.index("response.status==401orresponse.status==403")
        self.assertLess(denial, admission)
        self.assertIn(
            "phase==.sql_admissionand(request.operation==.admitorrequest.operation==.capture)"
            "andrequest.token==nullandresponse.status==503andacknowledgedand"
            'std.mem.eql(u8,response.body,"NotLeader")',
            delivery[denial:admission],
        )
        permit = function_flow(
            client.split("const SqlAdmission = struct", 1)[1], "failure"
        )
        self.assertIn("self.rejection_deadline_nsorelse", permit)
        self.assertIn("route.route.execution!=.replicated", permit)
        self.assertIn("route.admission_cancellation.check()", permit)
        self.assertIn("time.monotonicNs()>=deadline", permit)
        for name in ("capture", "captureFor"):
            self.assertNotIn("captureSqlAdmission(", function_flow(client, name))
        sql = (api / "table_reads.zig").read_text()
        scope = sql.split("const StatementRedirects = struct", 1)[1]
        for name in ("openRelationalStatement", "openSnapshotInputs"):
            body = function_flow(scope, name)
            attempt = body.rindex(name + "Once(")
            self.assertLess(body.index("redirects.rejected_count"), attempt)
            self.assertGreater(body.index("redirects.advanced(prior,err)"), attempt)
        self.assertIn("prior<self.rejected_count", function_flow(scope, "advanced"))
        refusal = function_flow(scope, "refusal")
        record = refusal.index("self.reject(fence,node)")
        self.assertIn("cause!=error.NotLeader", refusal[:record])
        self.assertIn("fence.admission_cancellation.check()", refusal[:record])

        # A failed sibling's terminal authority result must win before
        # ranked admission records a placement hint for any participant.
        ranked = sql.split("const RankedGroup = struct", 1)[1]
        admission = function_flow(ranked, "acquire")
        dispatch = admission.index("prepared.noteRedirect(")
        self.assertIn(
            "switch(err){error.IndexRebuilding,error.ReadUnavailable,"
            "error.GroupLeaderUnavailable=>{},else=>returnerr,}",
            admission[:dispatch],
        )
        redirect = function_flow(ranked, "noteRedirect")
        record = redirect.index("self.redirects.?.reject(group.catalog_fence,node)")
        for guard in (
            "group.retry_routeorelsereturn",
            "group.catalog_fence.route.execution!=.replicated",
            "group.consistency==.stale",
            "req.native_query_cut!=null",
            "req.remote_snapshot!=null",
            "req.identity_read_generation!=null",
            "if(owners.sealed)return",
            "trycheckQueryDeadline(req.*)",
            "platform_time.monotonicNs()>=end",
        ):
            self.assertIn(guard, redirect[:record])
        # SQL and ranked reads both remember all refused voters until
        # admission finishes. Reordering membership cannot create a cycle.
        reject = function_flow(scope, "reject")
        append = reject.index("entry.nodes.append(")
        self.assertIn("table_catalog.routeMatchesFence(", reject[:append])
        self.assertIn(
            "std.mem.indexOfScalar(u64,entry.nodes.items,node)!=null)"
            "returnerror.StatementPlacementExhausted",
            reject[:append],
        )
        self.assertLess(append, reject.index("self.rejected_count+=1"))
        resolve = function_flow(scope, "resolve")
        walk = resolve.index("table_router.placementRouteExcluding(")
        self.assertIn("table_catalog.routeMatchesFence(", resolve[:walk])
        self.assertIn("fence.admission_cancellation.check()", resolve[:walk])
        self.assertIn("entry.nodes.items", resolve[:walk])
        self.assertIn("fence.route.group_id,rejected)", resolve[walk:])
        retry = function_flow(sql, "acquireStatementInner")
        self.assertIn("deferprepared.clearRedirects()", retry)
        self.assertLess(
            retry.index("err==error.StatementPlacementExhausted"),
            retry.index("turn.canRediscoverOwner(err)"),
        )

    def test_retained_graph_calls_borrow_the_current_cancellation(self):
        api = ROOT / "antfly/src/api"
        client = (api / "retained_read_client.zig").read_text()
        dispatch = function_flow(client, "invokeGraphWithCancellation")
        self.assertIn("self.callAllocWithCancellation(", dispatch)
        self.assertIn("tryself.checkDelivery(self.deadline_ns,cancellation);", dispatch)
        self.assertIn("permissionFailure(err)", dispatch)
        owner = (api / "retained_read_owner.zig").read_text()
        invoke = function_flow(owner, "invokeGraph")
        self.assertIn(
            "graph.read.invokeWithCancellation(alloc,body,.fromAtomic(&graph.cancelled))",
            invoke,
        )
        self.assertIn("returnadmitPayload(alloc,&borrow,payload,null);", invoke)
        graph = (api / "graph_statement_source.zig").read_text()
        self.assertIn(
            "read.invokeWithCancellation(a,request,self.statement.input.cancellation)",
            function_flow(graph, "validate"),
        )
        self.assertIn(
            "request,self.statement.input.cancellation)",
            function_flow(graph, "callTyped"),
        )

    def test_local_archive_transforms_checkpoint_and_recover_replacement(self):
        root = ROOT / "antfly-embedded/src"
        storage = (root / "storage/encrypted_backup.zig").read_text()
        files = (root / "common/backup_files.zig").read_text()
        archive = function_flow(files, "writeArchive")
        for path in (
            "sealWithCipherControlled",
            "rewrapControlled",
            "rekeyWithCipherControlled",
        ):
            self.assertIn(f"codec.{path}(", archive)
        self.assertIn("trystaged.publishChecked(io,cancellation,null);", archive)
        frames = function_flow(storage, "transferFrames")
        loop = frames.index("while(true)")
        check = frames.index("trycancellation.check();", loop)
        self.assertLess(check, frames.index("trycursor.next("))
        for path in ("rewrapControlled", "initWithOptions"):
            flow = function_flow(storage, path)
            recovery = flow.index("tryenvelope.verifyIssued(")
            self.assertLess(recovery, flow.index("trywriteKeyEnvelope("))

    def test_semantic_source_grants_precede_embedding_and_cover_final_plan(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("fn resolveQueryKind(")
        end = source.index("pub const TableVisibility", start)
        resolve = "".join(t.value for t in tokens(source[start:end]))
        admit = resolve.index("tryserver.requireContextIndexQueryRead(")
        self.assertIn("if(self.source_access)|access|", resolve[:admit])
        self.assertLess(
            admit, resolve.index("internal_query_operations.planSemanticQueryKind(")
        )
        self.assertIn(".derived_release=release.checkpoint()", resolve[admit:])
        planner = (ROOT / "antfly/src/api/internal_query_operations.zig").read_text()
        plan = function_flow(planner, "planAdmittedQuery")
        self.assertLess(
            plan.index("tryadmission.revalidate();"),
            plan.index("ManagedEmbedder.initFromIndexesJsonWithOptions("),
        )
        self.assertIn(".check=QueryAdmission.check", plan)
        returned = function_flow(planner, "planSemanticQueryKind")
        self.assertLess(
            returned.index("tryadmission.revalidate();"),
            returned.index("returnresult;"),
        )
        start = source.index("fn executePlainPublicTableQueryWithDelivery(")
        end = source.index("const CatalogGraphReadContext = struct", start)
        flow = "".join(t.value for t in tokens(source[start:end]))
        parse = flow.index("query_api.parsePublicQueryRequestWithDeadline(")
        self.assertLess(flow.index("semantic_resolver.source_access="), parse)
        attach = flow.index("injectRowFilterIntoSearchRequest(")
        self.assertGreater(attach, parse)
        self.assertLess(attach, flow.index("tryself.requireContextIndexQueryRead("))

    def test_semantic_template_downloads_inherit_the_query_admission(self):
        root = ROOT / "antfly-embedded/src"
        source = (root / "inference/managed_embedder.zig").read_text()
        for name in ("embedQueryTemplateForEntry", "embedSparseQuery"):
            self.assertIn("renderQueryTemplateWithEntry(", function_flow(source, name))
        render = function_flow(source, "renderQueryTemplateWithEntry")
        self.assertIn("constconfig=queryTemplateRenderConfig(entry);", render)
        self.assertIn("embedding_template,query_json,config)", render)
        config = function_flow(source, "queryTemplateRenderConfig")
        self.assertIn(
            "if(entry.guarded_attempt)|attempt|config.fetch_guard=.{"
            ".ptr=attempt.guard.ptr,.check=attempt.guard.check,",
            config,
        )
        fetch = function_flow(
            (root / "template_remote.zig").read_text(),
            "downloadRemoteContentOutcomeAlloc",
        )
        self.assertLess(
            fetch.index("guard.check(guard.ptr)"), fetch.index("constoutcome=")
        )

    def test_artifact_release_covers_native_and_lake_delivery(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("fn executePlainPublicTableQueryWithDelivery(")
        ts = tokens(
            source[
                start : source.index("const CatalogGraphReadContext = struct", start)
            ]
        )
        values = [token.value for token in ts]
        body = values[values.index("{") + 1 :]
        flow = "".join(body)
        # The original sink can only be handed to the guarded pipeline.
        # The second 'delivery' is a method on the lifecycle bridge.
        self.assertEqual(
            [
                body[i - 1 : i + 2]
                for i, token in enumerate(body)
                if token == "delivery"
            ],
            [["=", "delivery", ";"], [".", "delivery", "("]],
        )
        bridge = source[
            source.index("const PublicQueryResult = struct") : source.index(
                "const PublicReadHandoff = struct"
            )
        ]
        admit = function_flow(bridge, "admit")
        hook = admit.index("tryself.handoff.assembled(")
        live = admit.index("tryPublicReadHandoff.check(self.guard);", hook)
        grants = admit.index("trygrant.revalidate();", live)
        self.assertLess(grants, admit.index("pages.exposed=true;"))
        for method, sink in (
            ("start", "start("),
            ("consume", "typed_result.?.deliver("),
        ):
            call = function_flow(bridge, method)
            self.assertLess(
                call.index("tryself.admit("), call.index("self.target." + sink)
            )
        self.assertIn("tryself.requireContextIndexQueryRead(", flow)
        self.assertIn(
            "constroot=LiveRootRead.init(&graph_binding.identity,table_name,graph_binding.context);",
            flow,
        )
        self.assertIn("if(root!=nullorsource_grant!=nullortracked!=null)", flow)
        self.assertIn(".root=root,", flow)
        self.assertIn("batch.foreign.original=tracked;", flow)
        self.assertIn(
            "query_req.req.graph_table_read_authorizer=batch.foreign.authorizer();",
            flow,
        )
        self.assertIn("batch.foreign.original=null;", flow)
        requested = flow.index("varrequested_delivery=delivery;")
        bridged = flow.index("sink.*=bridge.delivery();", requested)
        wrapped = flow.index(
            "varguarded_delivery=release.wrap(requested_delivery);", bridged
        )
        self.assertIn(
            ".grant=if(release.grant)|*grant|grantelsenull,", flow[requested:bridged]
        )
        self.assertIn("guard.parent=sink.authorization;", flow[wrapped:])
        self.assertIn("PublicReadHandoff.beforeDelivery", flow[wrapped:])
        self.assertIn("lake_request,guarded_delivery,resolver.lake_scope", flow)
        self.assertIn("constnative_delivery=if(guarded_delivery)", flow)
        self.assertEqual(
            flow.count("guard.finish(alloc,tryrelease.finish(alloc,result))"), 2
        )
        self.assertIn("returnowned_result;", flow)

    def test_shuffle_workers_inherit_the_admitted_read_before_job_reuse(self):
        source = (ROOT / "antfly/src/api/distributed_join.zig").read_text()
        for path in (
            "executeSupportedDistributedJoinFinalized",
            "executeSupportedDistributedJoinPartitions",
        ):
            flow = function_flow(source, path)
            self.assertLess(
                flow.index("prepareWorkerRead("), flow.index(".join=authorized")
            )
        self.assertIn(
            "encodeSupportedJoinClauseValue(",
            function_flow(source, "stableDistributedJoinJobId"),
        )
        self.assertIn(
            "join.worker_read", function_flow(source, "buildSupportedJoinClauseValue")
        )
        for kind in ("Finalize", "Partition", "Rows", "Unmatched"):
            flow = function_flow(source, f"parseJoin{kind}Request")
            self.assertIn("workerJoinFromWire(", flow)
        for path in (
            "executeJoinRowsLocalTyped",
            "executeJoinUnmatchedLocalTyped",
            "executeRightJoinDistributedBroadcastQuery",
            "executeRightJoinQueryParsedAlloc",
        ):
            self.assertIn("read.attach(", function_flow(source, path), path)

    def test_owned_join_and_foreign_results_recheck_the_bound_inputs(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("fn executePublicTableQueryDispatchWithIdentity(")
        end = source.index("fn encodeForeignPublicTableQueryResponseAlloc(", start)
        flow = "".join(t.value for t in tokens(source[start:end]))
        self.assertEqual(flow.count("join_reads.revalidate("), 2)
        self.assertIn("resolver.buffered_reads=&join_reads;", flow)
        right_plan = function_flow(source, "buildOwnedSearchRequestFromQueryValue")
        parse = right_plan.index("query_api.parsePublicQueryRequestWithDeadline(")
        self.assertLess(right_plan.index("semantic_resolver.source_access="), parse)
        self.assertLess(
            right_plan.index("queryEmbeddingSecurityScope(join.identity)"), parse
        )
        admission = right_plan.index("self.requireContextIndexQueryRead(")
        self.assertLess(parse, admission)
        self.assertLess(admission, right_plan.index("returnowned;"))
        self.assertEqual(flow.count("LiveRootRead.finishJson("), 3)
        self.assertEqual(flow.count("&parsed_join.join,json)"), 2)
        self.assertIn("table_name,context,null,json)", flow)
        start = source.index("const LiveRootRead = struct")
        end = source.index("const DerivedRead = struct", start)
        guard = "".join(t.value for t in tokens(source[start:end]))
        self.assertIn("errdefera.free(json);", guard)
        self.assertIn("next=right.nested_join", guard)
        right = guard.index("tryrelease.check(a,right.right_table,request,.bound);")
        self.assertIn(
            "tryrelease.confirm(request);",
            guard[right : guard.index("returnjson;", right)],
        )

    def test_derived_decisions_recheck_each_dispatch_window(self):
        root = ROOT / "antfly-embedded/src/functions"
        query = (root / "query_eval.zig").read_text()
        self.assertIn(
            ".derived_release=req.derived_release,",
            "".join(t.value for t in tokens(query)),
        )
        runtime = (root / "runtime.zig").read_text()
        batch = runtime.split("fn evaluateOrdinaryCore(", 1)[1].split(
            "fn evaluateWithCascades(", 1
        )[0]
        windows = "".join(t.value for t in tokens(batch)).split(
            "tryself.checkRelease();"
        )
        # Fast embedding and generation paths bypass the worker pool.
        self.assertEqual(len(windows), 7)
        for dispatch, body in zip(
            ("batchPartial(", "generateBatchPartial(", "group.await("), windows[1::2]
        ):
            self.assertIn(dispatch, body)
        self.assertIn(
            "if (self.release_failure) |err| return err;",
            runtime.split("fn evaluateCore(", 1)[1].split(
                "fn evaluateOrdinaryCore(", 1
            )[0],
        )

    def test_passage_generation_shares_read_grants_and_delivery_across_runners(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        handlers = (api / "httpx_handler.zig").read_text()
        retrieval = (api / "retrieval_agent.zig").read_text()
        generation = (api / "agent_generation.zig").read_text()
        passages = function_flow(retrieval, "generateFromPassages")
        self.assertIn("runner.executeMemoryModule(", passages)
        self.assertNotIn(".vtable.memory_module", passages)
        dispatch = function_flow(retrieval, "executeMemoryModule")
        before, after = dispatch.split("invoke(self.ptr,")
        self.assertIn("tryself.check()", before)
        self.assertIn(".context=&self,.check_fn=checkModule", after)
        self.assertIn("tryrunner.check()", function_flow(retrieval, "checkModule"))
        self.assertIn("tryself.check()", after.split("catch|err|", 1)[1].split("};")[0])
        self.assertIn("tryself.check();returnbytes;", after)

        for source, name in (
            (handlers, "AgentGenerationRunner"),
            (server, "ServerAgentGenerationRunner"),
        ):
            runner = source.split(f"const {name} = struct", 1)[1]
            self.assertIn(
                ".memory_module=generateWithMemoryModule",
                function_flow(runner, "iface"),
            )
            handoff = function_flow(runner, "generateWithMemoryModule")
            self.assertIn("server.generateFromModule(a,body,&runner.delivery,", handoff)
            self.assertIn("authorization,runner.managed_connections", handoff)
            self.assertNotIn("invokeInferenceConnection", handoff)

        submit = function_flow(server, "generateFromModule")
        hold = submit.index("delivery.beginModule(context,&authorization)")
        attempt = submit.index("invokeInferenceConnectionWithRequest(")
        self.assertIn("defercall.release();", submit[hold:attempt])
        self.assertIn("tryauthorization.check();", submit[hold:attempt])
        self.assertIn(".attempt_observer=call.attemptObserver()", submit[attempt:])
        self.assertIn("tryauthorization.check();", submit[attempt:])
        acquire = function_flow(generation, "beginModule")
        self.assertIn("self.pool.acquire(context,authorization.*)", acquire)
        self.assertIn(".submitted=&self.submitted", acquire)
        observer = function_flow(generation, "attemptObserver")
        self.assertIn("self.guard.observer()", observer)
        self.assertIn(".before_send=Observer.beforeSend", observer)

    def test_agent_delivery_keeps_the_node_endpoint_with_its_credential(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        handler = (api / "httpx_handler.zig").read_text()
        creation = function_flow(server, "agentGeneration")
        self.assertIn(
            "AgentGeneration.init(&self.generation_pool,self.configuredInferenceAPIURL(),self.cfg.inference_api_key)",
            creation,
        )
        # The delivery object carries the node connection, independent of
        # whether a caller uses a foreground, job, A2A or query builder runner.
        owners = (
            (server, "ServerAgentGenerationRunner"),
            (server, "QueryBuilderGenerationRunner"),
            (handler, "AgentGenerationRunner"),
        )
        for source, owner in owners:
            runner = source.split(f"const {owner} = struct", 1)[1]
            handoff = function_flow(runner, "executeChain")
            self.assertIn("runner.delivery.executeChain(", handoff)
            self.assertNotIn(".inference_api_key=", handoff)
            self.assertNotIn(".default_endpoint=", handoff)
        delivery = (api / "agent_generation.zig").read_text()
        dispatch = function_flow(delivery, "executeChain")
        before, send = dispatch.split("generating.executeChainWithOptions(")
        for assignment in (
            "execution.default_endpoint=self.inference_api_url",
            "inference_api_key=self.inference_api_key",
            "execution.deadline_ns=context.deadline_ns",
            "execution.cancellation=context.cancellationorelse.none",
        ):
            self.assertIn(f"effective.{assignment};", before)
        self.assertIn("chain,effective,messages)", send)

    def test_agent_queue_preserves_the_read_grant_until_dispatch(self):
        api = ROOT / "antfly/src/api"
        handler = (api / "httpx_handler.zig").read_text()
        runner = handler.split("const AgentGenerationRunner = struct", 1)[1]
        handoff = function_flow(runner, "executeChain")
        self.assertIn(
            ".authorization=ApiHttpServer.ManagedReadFence.generationControl(&runner.admission)",
            handoff[handoff.index("runner.delivery.executeChain(") :],
        )
        source = (api / "agent_generation.zig").read_text()
        dispatch = function_flow(source, "executeChain")
        lease = dispatch.index("self.pool.acquire(context,options.authorization)")
        self.assertLess(lease, dispatch.index("self.pool.networkIo()"))
        self.assertLess(lease, dispatch.index("generating.executeChainWithOptions("))

        # An idle slot, an oversubscribed pool and a delayed handoff must
        # all consult the same read fence. A queue cancellation carries the
        # original error so a denial cannot become retryable overload.
        acquire = function_flow(source, "acquire")
        check = function_flow(source.split("const Wait = struct", 1)[1], "check")
        self.assertIn("tryself.authorization.check();", check)
        reserve = acquire.index("self.outstanding.tryAcquireLease(")
        self.assertIn(".authorization=authorization,", acquire[:reserve])
        self.assertIn("trywait.check();", acquire[:reserve])
        queue = acquire.index("self.active.acquire(", reserve)
        self.assertIn("trywait.check();", acquire[reserve:queue])
        release = acquire.index("errdeferslot.release();", queue)
        self.assertIn(".is_cancelled=Wait.cancelled,", acquire[queue:release])
        self.assertIn("if(failure)|cause|returncause;", acquire[queue:release])
        self.assertIn(
            "trywait.check();", acquire[release : acquire.index("return.{.ticket=")]
        )

    def test_typed_decisions_recheck_after_provider_admission(self):
        root = ROOT / "antfly-embedded/src"
        runtime = (root / "functions/runtime.zig").read_text()
        batch = function_flow(runtime, "evaluateOrdinaryCore")
        self.assertLess(
            batch.index("if(self.derived_release!=null)batch_size=1;"),
            batch.index("if(jobs.len==1)job.run()"),
        )
        job = function_flow(runtime.split("const Job = struct", 1)[1], "invoke")
        guard = job.index("reservation.admission_guard=")
        observer = job.index("constobserver=reservation.observer();", guard)
        self.assertIn("self.runtime.admissionGuard()", job[guard:observer])
        self.assertIn(
            "tryobserver.before(", job[observer : job.index("embedded.decideJson(")]
        )
        self.assertIn(".attempt_observer=observer,", job[job.index("http.post(") :])
        limits = (root / "common/provider_limits.zig").read_text()
        admission = function_flow(
            limits.split("pub const TokenReservation = struct", 1)[1], "before"
        )
        reserved = admission.index("tryself.limiter.beforeCost(")
        self.assertIn("tryguard.revalidate();", admission[:reserved])
        release = admission.index("errdeferLimiter.after(self.limiter,null);", reserved)
        self.assertIn("tryguard.revalidate();", admission[release:])

    def test_named_embedding_grant_reaches_local_and_remote_attempts(self):
        root = ROOT / "antfly-embedded/src"
        source = (root / "functions/embedding_decisions.zig").read_text()
        self.assertIn(
            ".embedding_guard=runtime.admissionGuard(),",
            function_flow(source, "batchPartial"),
        )
        tasks = (root / "common/inference_tasks.zig").read_text()
        self.assertIn(
            ".admission_guard=self.embedding_guard,",
            function_flow(tasks, "initEmbedder"),
        )
        managed = (root / "inference/managed_embedder.zig").read_text()
        self.assertIn(
            ".guarded_attempt=if(options.admission_guard)|guard|",
            function_flow(managed, "buildManagedEmbeddingEntry"),
        )
        self.assertIn(
            "attempt.quota=entry.quota.?.limiter();",
            function_flow(managed, "attachProviderQuota"),
        )
        # Every local embedding dispatch, including capability discovery,
        # goes through the same check before calling and after returning.
        local = function_flow(managed, "callLocalEmbedding")
        before, after = local.split("AntflyProviderBoundary.call(")
        check = "tryattempt.guard.revalidate();"
        self.assertIn(check, before)
        failure, success = after.split("errdeferswitch(")
        self.assertIn(check, failure)
        self.assertIn(check, success[: success.index("returnresult;")])
        self.assertCountEqual(
            list(
                operations(
                    managed, {"call", "callRemote"}, receiver="AntflyProviderBoundary"
                )
            ),
            [
                ("decideJson", "call"),
                ("generateJson", "call"),
                ("callLocalEmbedding", "call"),
            ],
        )
        for method in (
            "sparseCacheRevisionWithContext",
            "sparseCacheRevision",
            "discoveredEmbeddingLeaseForShape",
            "embedDenseRasterItemsControlled",
            "embedWithEntryPartsForTaskOnce",
            "embedPartItemsWithEntry",
            "embedSparseBatchForTask",
            "embedBatchWithEntryForTaskOnce",
        ):
            self.assertIn("entry.callLocalEmbedding(", function_flow(managed, method))
        remote = function_flow(managed, "embeddingAttemptObserver")
        self.assertIn(
            "if(entry.guarded_attempt)|*attempt|returnattempt.observer();", remote
        )
        limits = (root / "common/provider_limits.zig").read_text()
        admission = function_flow(
            limits.split("pub const GuardedAttempt = struct", 1)[1], "before"
        )
        reserved = admission.index("tryLimiter.before(")
        self.assertIn("tryself.guard.revalidate();", admission[:reserved])
        release = admission.index(
            "errdeferif(self.quota)|quota|Limiter.after(quota,null);", reserved
        )
        self.assertIn("tryself.guard.revalidate();", admission[release:])

    def test_reranker_rechecks_grants_on_retries_and_preserves_denial(self):
        root = ROOT / "antfly/src"
        query = function_flow(
            (root / "api/query_post_processing.zig").read_text(), "applyReranker"
        )
        call = query.index("rerankContentWithOptions(")
        self.assertIn(".admission_guard=if(gate.release!=null)", query[:call])
        self.assertIn(
            "if(gate.failure)|err|", query[call : query.index("scorescatch", call)]
        )
        source = (root / "reranking/mod.zig").read_text()
        flow = function_flow(source, "rerankContentWithOptions")
        dispatch = "tryrepair_failure.checkAdmissionDispatch(request_context);"
        self.assertEqual(flow.count(dispatch), 2)
        self.assertEqual(
            flow.count(
                dispatch + "if(options.admission_guard)|guard|tryguard.revalidate();"
            ),
            2,
        )
        self.assertEqual(
            flow.count("options.attemptObserver(quota,&guarded_attempt)"), 4
        )
        self.assertNotIn("quota.limiter().observer(", flow)
        # Every local or remote provider returns owned scores. Require the
        # same authority check on successful handoff, before validation.
        score_calls = re.findall(r"tryvalidateScores\(([^;]+)\);", flow)
        self.assertEqual(len(score_calls), 6)
        for args in score_calls:
            self.assertTrue(args.endswith(",documents.len,options.admission_guard"))
        scores = function_flow(source, "validateScores")
        self.assertLess(
            scores.index("if(admission)|guard|tryguard.revalidate();"),
            scores.index("if(scores.len!=document_count)"),
        )
        # A denied owner remains terminal. Other provider failures pass the
        # same grant, cancellation and deadline checks before classification.
        failure = query[call:].split("scorescatch|err|{", 1)[1]
        check = failure.index("trygate.revalidate()")
        self.assertIn("permissionFailure(err))returnerr;", failure[:check])
        self.assertLess(check, failure.index("returnrerankerError("))

    def test_provider_discovery_guards_cached_results_and_physical_attempts(self):
        embedded = ROOT / "antfly-embedded/src/inference"
        for path, method, binding in (
            (
                embedded / "managed_embedder.zig",
                "discoverRemoteEmbeddingLease",
                "&attempt.guard",
            ),
            (
                ROOT / "antfly/src/reranking/mod.zig",
                "rerankContentWithOptions",
                "guard",
            ),
        ):
            flow = function_flow(path.read_text(), method)
            lookup = flow.index(".getOrDiscoverLeaseWithContext(")
            self.assertIn(f"DiscoveryAdmission.fromGuard({binding})", flow[:lookup])
            self.assertIn(
                ".admission=if(admission)|*guard|guardelsenull,", flow[lookup:]
            )
        capabilities = (embedded / "remote_capabilities.zig").read_text()
        entry = function_flow(capabilities, "getOrDiscoverLeaseWithContext")
        before, after = entry.split("self.lookupLease(")
        for side in (before, after):
            self.assertIn("tryguard.revalidate();", side)
        lookup = function_flow(capabilities, "lookupLease")
        self.assertIn(
            "if(wait_context.admission!=null)wait_context.refresh_in_background=false;",
            lookup,
        )
        for operation in ("discoverWithContextOnce", "loadMissingModelInstance"):
            self.assertIn(
                ".attempt_observer=context.observer(),",
                function_flow(capabilities, operation),
            )

    def test_generated_windows_and_retries_inherit_grants(self):
        root = ROOT / "antfly-embedded/src"
        decision = (root / "functions/runtime.zig").read_text()
        for caller in ("resolveGenerator", "generateBatchPartial"):
            self.assertIn("self.constrainedRuntime(", function_flow(decision, caller))
        setup = function_flow(decision, "constrainedRuntime")
        self.assertIn(".authorization=if(self.derived_release!=null)", setup)
        self.assertIn(".check_fn=authorizeGeneration", setup)
        self.assertIn(
            "tryauthorizeInvocation(@constCast(ptr));",
            function_flow(decision, "authorizeGeneration"),
        )
        self.assertIn(
            "tryself.checkRelease();", function_flow(decision, "authorizeInvocation")
        )
        provider = (root / "generating/constrained_runtime.zig").read_text()
        discovery = function_flow(provider, "resolveCapabilities")
        before = discovery.index("tryauthorization.check();")
        local = discovery.index("managed.AntflyProviderBoundary.call(")
        remote = discovery.index("self.cache.getOrDiscoverLeaseWithContext(")
        self.assertLess(before, local)
        self.assertIn("context.admission=&admission;", discovery[before:remote])
        self.assertIn("tryauthorization.check();", discovery[local:remote])
        flow = function_flow(provider, "invoke")
        retry = flow.index("while(true){")
        guard = flow.index("tryself.runtime.options.authorization.check();", retry)
        self.assertLess(guard, flow.index("generating.executeChainWithOptions("))
        self.assertEqual(flow.count("generating.executeChainWithOptions("), 1)
        self.assertIn(
            ".authorization=self.runtime.options.authorization,", flow[guard:]
        )

    def test_restore_graph_progress_inherits_mounted_storage(self):
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        mount = "self.core.primary_store_owner.storageMount()"
        persist = function_flow(db, "updateRestoreGraphOwnershipCursorWithIo")
        resume = function_flow(
            db, "repairRestoreRuntimeStateStepIfNeededWithIoAndRepairOptions"
        )
        self.assertIn(f"state.encodeGraphCursor(alloc,{mount},cursor)", persist)
        self.assertIn(f"state.openGraphCursor(alloc,{mount})", resume)
        self.assertNotIn("hexToBytesAlloc(alloc,state.graph_ownership_cursor)", resume)

    def test_graph_grants_reach_delivery_with_fresh_catalog_resolution(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        start = source.index("const DerivedRead = struct")
        end = source.index("const CatalogGraphReadContext = struct", start)
        guard, execution = source[start:end].split(
            "fn executePlainPublicTableQueryWithDelivery("
        )
        guard = "".join(t.value for t in tokens(guard))
        execution = "".join(t.value for t in tokens(execution))
        self.assertIn("foreign=qa.ForeignReads.init(retained.allocator(),", execution)
        self.assertIn("consttracked=foreign.authorizer();", execution)
        self.assertIn("query_req.req.graph_table_read_authorizer=auth;", execution)
        self.assertIn(".foreign=&foreign,", execution)
        root = guard.index("tryrelease.check(self.alloc,root.table,request,.bound);")
        producer = guard.index("tryfresh_source.revalidateAt(&release);", root)
        foreign = guard.index("tryself.revalidateForeign(&release);", producer)
        self.assertIn("tryrelease.confirm(request);", guard[foreign:])
        self.assertIn("fresh.resolver=&resolver;", guard)
        self.assertIn(
            ".revision=admitted.resolver.revision,.read_release=shared", guard
        )
        self.assertIn(".ctx=current,.authorize_table=ReadRelease.authorizeGraph", guard)
        self.assertIn(
            "self.foreign.revalidateWith(self.alloc,fresh.authorizer())", guard
        )

    def test_graph_attempt_rechecks_foreign_grants_before_returning_results(self):
        source = (ROOT / "antfly/src/api/distributed_graph.zig").read_text()
        ts = tokens(source)
        pairs = delimiter_pairs(ts)
        values = [token.value for token in ts]
        start = next(
            i
            for i, name in enumerate(values)
            if name == "executeCrossRangeOnce" and values[i - 1] == "fn"
        )
        body = values.index("{", pairs[start + 1] + 1)
        attempt = "".join(values[body + 1 : pairs[body]])
        self.assertIn(
            "scoped.graph_table_read_authorizer=grants.authorizer();", attempt
        )
        self.assertIn(
            "executeSingleCrossRange(alloc,catalog,query_worker,table_name,scoped,",
            attempt,
        )
        loop = attempt.index("for(sorted_query_indexes,0..)")
        guard = attempt.index(
            "if(req.derived_release)|release|tryrelease.revalidate()", loop
        )
        foreign = attempt.index("if(i!=0)trygrants.revalidate(alloc);", loop)
        self.assertLess(foreign, guard)
        self.assertLess(guard, attempt.index("executeSingleCrossRange("))
        self.assertEqual(attempt.count("returnresults"), 1)
        check = "if(req.derived_release)|release|tryrelease.revalidate();"
        self.assertTrue(
            attempt.endswith("trygrants.revalidate(alloc);" + check + "returnresults;")
        )

        retrievers = (
            ROOT / "antfly/src/api/distributed_graph_retrievers.zig"
        ).read_text()
        dispatch = function_flow(
            retrievers.split("pub const AcrossGroupsFanout", 1)[1], "call"
        )
        before, after = dispatch.split("self.func(")
        handoff = "tryquery_authorization.checkCoordinator(&req);"
        self.assertTrue(before.endswith(handoff + "varresult="))
        self.assertIn(
            "catch|err|returnquery_authorization.coordinatorFailure(&req,err);"
            "errdeferresult.deinit();" + handoff + "returnresult;",
            after,
        )

    def test_ranked_graph_followups_keep_the_selected_shard_generations(self):
        api = ROOT / "antfly/src/api"
        ranked = (api / "distributed_graph_retrievers.zig").read_text()
        selection = function_flow(ranked, "callSelected")
        # Only a retained, immutable cover can use the route as a carrier.
        carrier, pinned = selection.split(
            "consttokens=source.shard_identity_read_generations;"
        )
        self.assertIn("if(usesRetainedQueryCarrier(req))", carrier)
        self.assertIn("if(group_ids.len!=1)", carrier)
        before, reply = pinned.split("tryself.call(")
        self.assertIn("identityReadGenerationForGroup(null,tokens,group)", before)
        self.assertIn("consistency,generations);", reply)
        self.assertTrue(
            reply.endswith(
                "trydistributed_graph.validateMatchingSourceSnapshots(source,result);"
                "returnresult;}"
            )
        )
        for name in ("admitReachedMembers", "hydrateFinalPage"):
            followup = function_flow(ranked, name)
            self.assertIn("tryfanout.callSelected(", followup)
            self.assertNotIn("fanout.call(", followup)
        reads = (api / "table_reads.zig").read_text()
        for kind in ("provisioned", "hosted"):
            callback = function_flow(reads, kind + "AcrossGroupsFanoutCallback")
            self.assertIn(
                f"returnquery{kind.title()}AcrossGroupsAtGenerations("
                "self,alloc,group_ids,req,table_name,consistency,required_identity_generations);",
                callback,
            )

    def test_relation_aggregates_publish_once_after_rechecking_grants(self):
        source = (ROOT / "antfly/src/api/query_post_processing.zig").read_text()
        body = function_flow(source, "applyRelationAggregations")
        check = "trylocal.api_query_response.checkCoordinator(&req);"
        before, after = body.split("reader.read(")
        self.assertIn(check, before[before.index("for(groups.keys(),") :])
        self.assertIn(
            "catch|err|returnlocal.api_query_response.coordinatorFailure(&req,err);",
            after[: after.index("batches[ready]=read;")],
        )
        # No per-owner assignment may expose a partial result on later denial.
        copying, publication = after.split("@memcpy(combined[0..")
        self.assertIn(check, copying)
        self.assertEqual(body.count("meta.aggregation_results="), 1)
        self.assertLess(
            publication.index(check), publication.index("meta.aggregation_results=")
        )

    def test_agent_tree_roots_admit_and_recheck_the_graph_producers(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        flow = function_flow(server, "probeRetrievalIncomingEdges")
        dispatch = flow.index("distributed_graph.probeIncomingEdgesForKeysWithOptions(")
        for required in (
            "hasEffectiveRowFilter(",
            "self.requireContextIndexQueryRead(",
            "audience=selector.recorded_context_audience;",
            "scoped.coordinator_release=release.checkpoint();",
            "scoped.artifact_source=",
        ):
            self.assertIn(required, flow[:dispatch])
        self.assertEqual(flow[dispatch:].count("trygrant.revalidate();"), 2)
        for source in (server, (api / "httpx_handler.zig").read_text()):
            probe = function_flow(source, "probeIncomingEdges")
            self.assertIn("keys,catalog_identity,", probe)
        storage = ROOT / "antfly-embedded/src/storage"
        # The local transport can only discharge routing. Producer identity
        # and recorded audience must reach the common owner unchanged.
        local = function_flow(
            (api / "table_reads.zig").read_text(), "graphHydrateOnPreparedDb"
        )
        self.assertEqual(
            local.split("{", 1)[1],
            "varlocal=req;local.topology_epoch=0;"
            "returnexecuteStorageKernelGraphHydrate(alloc,db,local);}",
        )
        transport = function_flow(
            (storage / "query.zig").read_text(), "executeStorageKernelGraphHydrate"
        )
        admission, incoming = transport.split(
            "graphHasIncomingEdgesForInternalReadBoundedAt("
        )
        self.assertIn("tryreq.validateRecordedAudience();", admission)
        for field in (
            "req.incoming_index_identity.incarnation",
            "req.incoming_index_identity.config_hash",
            "req.identity_read_generation",
            "req.recorded_context_audience",
        ):
            self.assertIn(field, incoming.split("else")[0])
        owner = function_flow(
            (storage / "db/db.zig").read_text(),
            "graphHasIncomingEdgesForInternalReadBoundedAt",
        )
        guard = owner.index("tryself.requireRecordedContextAudience(")
        self.assertLess(
            owner.index("tryself.lockApplySharedForPortableRuntime();"), guard
        )
        self.assertLess(guard, owner.index(".hasIncomingEdgesManyAllocBoundedAt("))

    def test_graph_workers_revalidate_before_consuming_results(self):
        source = (ROOT / "antfly/src/api/distributed_graph.zig").read_text()
        for method, dispatch in (
            ("executeGraphExpand", "tryself.vtable.execute_graph_expand("),
            ("executeGraphHydrate", "tryself.vtable.execute_graph_hydrate("),
            ("executeGraphGetEdges", "tryfunc("),
            ("executeGraphGetEdgesBatch", "tryfunc("),
            ("resolveIncomingSourceGroups", "tryfunc("),
        ):
            with self.subTest(method=method):
                before, after = function_flow(source, method).split(dispatch)
                self.assertIn("tryself.revalidate();", before)
                self.assertIn("tryself.revalidate();return", after)
        child = function_flow(source, "forFanout")
        self.assertLess(
            child.index("tryself.revalidate();"),
            child.index("child.coordinator_release=null;"),
        )
        waves = (
            ("parallelPrefix", "reader.worker"),
            ("getEdgeSelection", "self.worker"),
            ("executeGraphExpandBatchesParallel", "worker"),
            ("hydrateHitsForKeys", "worker"),
        )
        for method, parent in waves:
            with self.subTest(wave=method):
                flow = function_flow(source, method)
                dispatch = flow.index("group.async(")
                self.assertLess(flow.index(f"{parent}.forFanout();"), dispatch)
                completed = flow.index("trygroup.await(io);", dispatch)
                self.assertLess(
                    flow.index(f"{parent}.revalidate();", completed),
                    flow.index("for(slots", completed),
                )

    def test_ranked_source_evidence_stays_on_the_trusted_host_path(self):
        # Only the routed host can attest to the physical index generations.
        # The wire decoder may carry this evidence into resolution. Other
        # page sources (including ordinary graph hydration) must omit it.
        evidence = "ranked_primary_table_id"
        encode = "encodeRankedPageAlloc"
        generated = "ranked_producer_audience"
        fields = {evidence, generated, encode}
        observed = []
        for tree in ("antfly/src", "antfly-embedded/src"):
            for path in (ROOT / tree).rglob("*.zig"):
                source = path.read_text()
                if not any(field in source for field in fields):
                    continue
                for owner, name in operations(
                    source, fields, writes_only={evidence, generated}
                ):
                    if name in fields:
                        observed.append(
                            (path.relative_to(ROOT).as_posix(), owner, name)
                        )
        self.assertCountEqual(
            observed,
            [
                (
                    "antfly-embedded/src/storage/db/context_host_json.zig",
                    "pageFrom",
                    generated,
                ),
                ("antfly/src/api/context_host.zig", "hitsPageAlloc", encode),
                (
                    "antfly-embedded/src/storage/db/context_host_json.zig",
                    "pageFrom",
                    evidence,
                ),
            ],
        )

    def test_new_api_requests_require_authorization_review(self):
        api = ROOT / "antfly/src/api"
        actual = Counter(
            (p.relative_to(api).as_posix(), name)
            for p in api.rglob("*.zig")
            for name in fresh_search_requests(p.read_text())
        )
        # Derived reads go through query_authorization. Pin the other
        # constructors by path, function and count, even in test helpers.
        self.assertEqual(
            actual,
            Counter(
                {
                    ("query_authorization.zig", "derive"): 1,
                    ("ard/query.zig", "parseSearchRequest"): 2,
                    ("http_server.zig", "authorizeProjection"): 1,
                    # Authorization selector only, never executed.
                    ("http_server.zig", "resolveQueryKind"): 1,
                    ("http_server.zig", "probeRetrievalIncomingEdges"): 1,
                    (
                        "http_server.zig",
                        "encodeForeignPublicTableQueryResponseAlloc",
                    ): 1,
                    # Third-party provider request bodies.
                    ("web_search.zig", "requestBody"): 2,
                    # Fixtures outside Zig test blocks.
                    ("query_authorization_test.zig", "request"): 1,
                    ("distributed_graph.zig", "testResultRefFailClosedGuards"): 2,
                    (
                        "distributed_graph.zig",
                        "testHydrateIdentityGenerationAndCrossRangeOrdinalBoundary",
                    ): 1,
                    (
                        "distributed_graph.zig",
                        "testPerShardSnapshotsAcrossGraphPhases",
                    ): 1,
                    ("table_writes.zig", "implementationTests"): 3,
                    # Includes hierarchy, vector routing, graph anchor grants
                    # and role or grant loss at the group handoff, plus the
                    # graph fusion and page projection request fixtures.
                    # Includes the pre-admission readiness fallback and its
                    # terminal denial case on a single request.
                    ("table_reads.zig", "consumerTests"): 43,
                    ("internal_group_operations.zig", "consumerTests"): 1,
                    ("table_reads.zig", "implementationTests"): 25,
                    ("table_reads.zig", "checkFoldOwnership"): 1,
                    ("local_search_cohort_test.zig", "checkOwnerPair"): 2,
                    ("local_search_cohort_test.zig", "hybridOwners"): 2,
                    ("local_search_cohort_test.zig", "statsCancellation"): 1,
                    ("local_search_cohort_test.zig", "namedTextLists"): 1,
                    ("local_search_cohort_test.zig", "sparseOwners"): 1,
                    ("table_reads/graph.zig", "consumerTests"): 2,
                }
            ),
        )

    def test_server_requests_outside_api_require_authorization_review(self):
        server = ROOT / "antfly/src"
        observed = Counter(
            (path.relative_to(server).as_posix(), owner)
            for path in server.rglob("*.zig")
            if not path.is_relative_to(server / "api")
            for owner in fresh_search_requests(path.read_text())
        )
        self.assertEqual(
            observed,
            Counter(
                {
                    # Storage ABI test probe, built by read_session_tests.zig.
                    ("read_session_client_probe_root.zig", "verifyRankedReader"): 1,
                    # The C ABI constructs deadline and cancellation controls.
                    ("capi/server_owner.zig", "searchStorageKernelQueryJson"): 1,
                    # The serverless adapter builds response and graph controls.
                    (
                        "serverless/api/http_handler.zig",
                        "executePlainPublicTableQueryJsonValueAlloc",
                    ): 1,
                    (
                        "serverless/api/http_handler.zig",
                        "handleTablePublicGraphQueryRequestValue",
                    ): 1,
                    ("tools/hbc_trace.zig", "debugGlobalApprox"): 1,
                    ("tools/hbc_leaf_debug.zig", "debugGlobalApprox"): 1,
                    ("vopr/distributed_query.zig", "run"): 1,
                }
            ),
        )

    def test_derived_requests_inherit_grants_and_discard_cached_authority(self):
        source = (ROOT / "antfly/src/api/query_authorization.zig").read_text()
        # Exhaustive Zig switches require a decision for each new field, but
        # cannot detect moving an existing grant into operator-controlled inputs.
        policy = {
            field: origin
            for fields, origin in re.findall(
                r"((?:\.\w+,)+)=>\.(\w+)", function_flow(source, "fieldSource")
            )
            for field in re.findall(r"\.(\w+)", fields)
        }
        for field in (
            "authorization_filter_query_json",
            "graph_table_read_authorizer",
            "derived_release",
            "recorded_context_audience",
            "privacy_policy_version",
            "index_alias_fences",
            "prepared_read_table_id",
            "identity_read_generation",
            "remote_snapshot",
            "native_query_cut",
            "graph_owning_table",
        ):
            self.assertEqual(policy[field], "inherit", field)
        for field in (
            "document_authority_mode",
            "document_authority_group",
            "hierarchy_parent_admitted",
            "resolved_doc_filter",
            "resolved_text_doc_filter",
            "resolved_doc_filter_wire_context",
        ):
            self.assertEqual(policy[field], "reset", field)

        derive = function_flow(source, "derive")
        self.assertIn(".inherit=>@field(child,name)=@field(parent,name)", derive)
        self.assertIn(".predicate,.reset=>{}", derive)
        # Identity scans must keep row policy even without a retrieval filter.
        self.assertIn(
            "child.filter_query_json=parent.authorization_filter_query_json;"
            "if(scope==.retrieval){if(parent.filter_query_json.len!=0){",
            derive,
        )
        graph = function_flow(source, "admitted")
        self.assertIn(".table_authorizer=req.graph_table_read_authorizer,", graph)
        self.assertIn(
            ".filter_query_json=if(req.filter_query_json.len>0)"
            "req.filter_query_jsonelsereq.authorization_filter_query_json,",
            graph,
        )

    def test_retained_match_anchors_share_the_search_row_grant_encoding(self):
        api = ROOT / "antfly/src/api"
        auth = (api / "query_authorization.zig").read_text()
        encoder = function_flow(auth, "filterWithRowGrantAlloc")
        self.assertIn("returnalloc.dupe(u8,row_filter_json)", encoder)
        self.assertIn(
            r'"{{\"conjuncts\":[{s},{s}]}}",.{filter_json,row_filter_json}', encoder
        )
        server = (api / "http_server.zig").read_text()
        for producer in (
            "injectRowFilterIntoSearchRequest",
            "injectRowFilterIntoScanRequest",
        ):
            flow = function_flow(server, producer)
            self.assertIn(
                ".filterWithRowGrantAlloc(alloc,req.filter_query_json,row_filter_json)",
                flow,
            )
            self.assertIn("req.filter_query_json=effective;", flow)
        reads = (api / "table_reads.zig").read_text()
        anchor = function_flow(reads, "completeGraphMatchAnchorFilterAlloc")
        self.assertIn("constfilter=anchor.filter.filter_query_json;", anchor)
        self.assertIn("constauthorization=req.authorization_filter_query_json;", anchor)
        self.assertIn(
            'returntryquery_authorization.filterWithRowGrantAlloc(alloc,filterorelse"",authorization);',
            anchor,
        )
        owner = function_flow(reads, "prepareInlineAuthority")
        self.assertLess(
            owner.index("trylocal_query_contract.validateInlineAuthority(a,req.*);"),
            owner.index('req.authorization_filter_query_json="";'),
        )
        contract = (
            ROOT / "antfly-embedded/src/api/query_execution_contract.zig"
        ).read_text()
        self.assertIn(
            "stripInjectedPolicyAlloc(a,req.filter_query_json,req.authorization_filter_query_json)"
            "orelsereturnerror.Forbidden;",
            function_flow(contract, "validateInlineAuthority"),
        )

    def test_graph_alias_inherits_source_cut_after_physical_resolution(self):
        graph = (ROOT / "antfly/src/api/distributed_graph.zig").read_text()
        flow = function_flow(graph, "ensureTable")
        resolved = flow.index("owned_name=physical")
        source = flow.index(
            "allowedandstd.mem.eql(u8,owned_name,self.source_table)", resolved
        )
        published = flow.index("self.tables.put(", source)
        inherited = flow[source:published]
        for field in (
            "topology_epoch",
            "identity_read_generation",
            "identity_read_generations",
            "resolved_doc_filter",
            "resolved_doc_filter_wire_context",
        ):
            self.assertIn(f"{field}=self.source.{field};", inherited)
        self.assertIn("self.source.exclusion_query_json", inherited)
        self.assertIn("self.source.filter_query_json", inherited)
        # Read the physical graph configuration once. Both endpoint ownership
        # and edge routing must refer to that same admitted generation.
        descriptor = "if(allowed)tryself.graphDescriptor(owned_name)"
        self.assertIn(descriptor, inherited)
        self.assertLess(
            inherited.index(descriptor),
            inherited.index(
                "!fence.matches(graph_index.identity.incarnation,graph_index.identity.config_hash)"
            ),
        )
        configuration = function_flow(graph, "readGraphDescriptor")
        self.assertIn(
            ".projects_endpoints=graphSourceProjectsEndpoints(lookup.config),",
            configuration,
        )
        self.assertIn(
            ".canonical_edges=(trygraphConfigNeedsCanonicalEdges(lookup.config))ortable.statement_timeline!=null,",
            configuration,
        )

    def test_graph_projection_requires_target_owner_admission(self):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        flow = function_flow(source, "authorizeProjection")
        self.assertIn(".include_all_fields=false", flow)
        admission = flow.index("tryself.server.requireContextIndexQueryRead(")
        audience = flow.index(
            "returnquery.recorded_context_audienceorelseerror.Forbidden"
        )
        self.assertIn(
            "physical_name,&query,self.identityorelsereturnerror.Forbidden",
            flow[admission:audience],
        )

    def test_candidate_queries_cannot_skip_physical_table_admission(self):
        source = (ROOT / "antfly/src/api/distributed_candidate_source.zig").read_text()
        # Background resolution can use one direct point lookup. Interactive
        # reads enter queryCandidates before that fallback.
        self.assertEqual(len(list(operations(source, {"lookup"}, receiver="reads"))), 1)
        self.assertCountEqual(
            list(operations(source, {"query", "scan"}, receiver="reads")),
            [
                ("queryCandidates", "query"),
                ("scanPrefixFn", "scan"),
            ],
        )

    def test_resolver_preserves_original_admission_through_release(self):
        api = ROOT / "antfly/src/api"
        derive = function_flow((api / "query_authorization.zig").read_text(), "derive")
        self.assertIn("operation:Operation)", derive)
        http = function_flow((api / "httpx_handler.zig").read_text(), "resolverRequest")
        dispatch = http.index(".handle(")
        self.assertIn("ManagedReadFence.agent(identity)", http[:dispatch])
        self.assertIn("generationControl(&admission)", http[dispatch:])
        self.assertIn("releaseArtifactRead(ctx,admission,&result)", http[dispatch:])
        resolve = function_flow((api / "resolvers.zig").read_text(), "resolveQuery")
        self.assertIn(".confirm=Bridge.confirm", resolve)
        self.assertIn("self.admission.check()", resolve)
        source = (api / "distributed_candidate_source.zig").read_text()
        for name, dispatch, release in (
            ("queryCandidates", "reads.query(", "returnresult;"),
            ("scanPrefixFn", "reads.scan(", "resultorelsereturn"),
            ("consumeQueryHits", "for(", "tryconsume("),
        ):
            flow = function_flow(source, name)
            start = flow.index(dispatch)
            self.assertIn(".confirmRead()", flow[start : flow.index(release, start)])

    def test_new_request_guard_detects_literal_and_inferred_construction(self):
        source = """
            test "fixture" { _ = SearchRequest{}; }
            fn ok() SearchRequest { return auth.derive(req, .retrieval, .{}); }
            fn lost() SearchRequest { return .{}; }
            fn testAlias() !Alias { return .{}; }
            const Alias = Request;
            const Request: type = @import("db.zig").types.SearchRequest;
            fn renamed() void { _ = Request{}; const item: Alias = .{}; }
            fn more() void { const r: types.SearchRequest = .{}; _ = types.SearchRequest{}; }
        """
        self.assertEqual(
            list(fresh_search_requests(source)),
            ["lost", "testAlias", "renamed", "renamed", "more", "more"],
        )


class GuardedVectorMergePolicy(unittest.TestCase):
    server = ROOT / "antfly/src"
    storage = ROOT / "antfly-embedded/src/storage/db"

    def ordered(self, flow, *checks):
        start = 0
        for check in checks:
            offset = flow.find(check, start)
            self.assertGreaterEqual(offset, 0, f"missing or out of order: {check}")
            start = offset + len(check)

    def test_guarded_admission_cannot_fall_through_to_ordinary_online_merge(self):
        runtime = (self.server / "data/runtime.zig").read_text()
        # An old controller understands eligible but cannot enforce a
        # producer seal. Raft uses a separate, non-online fallback.
        self.ordered(
            function_flow(runtime, "readOwnedOnlineMerge"),
            "trymounted.observeOnlineMerge(alloc,table,token,context,false,minimum,parsed.value.guarded_vectors,access)",
            "if(parsed.value.guarded_vectors){parsed.value.guarded_vectors=parsed.value.eligible;parsed.value.eligible=false;}",
        )
        self.ordered(
            function_flow(runtime, "onlineMergeIo"),
            "parsed.value.eligible=parsed.value.eligibleandprotocol_supportedand!parsed.value.guarded_vectors;",
            "parsed.value.guarded_vectors=false;",
        )
        driver = (self.server / "metadata/online_merge_driver.zig").read_text()
        self.ordered(
            function_flow(driver, "admit"),
            "if(donor.guarded_vectorsorreceiver.guarded_vectors){",
            "if(context.authority!=.quepaxaor!donor.guarded_vectorsor!receiver.guarded_vectors)returnnull;",
            "if(donor.eligibleorreceiver.eligible)returnnull;",
            "initial.version=2;",
            "if(!artifactCatalogsCompatible(donor.artifact_catalog,receiver.artifact_catalog))returnnull;",
        )
        state = (self.server / "metadata/online_merge.zig").read_text()
        self.assertIn("returnself.version==2;", function_flow(state, "guardsVectors"))
        self.assertIn(
            'if(self.guardsVectors())return@import("topology_protocol.zig").guarded_vector_merge_version;',
            function_flow(state, "dagDecoderVersion"),
        )
        self.assertIn(
            "previous.version!=next.versionor!std.meta.eql(previous.scope,next.scope)or!std.meta.eql(previous.artifact_catalog,next.artifact_catalog)or!std.meta.eql(previous.receiver_artifact_catalog,next.receiver_artifact_catalog)",
            function_flow(state, "updateAllowed"),
        )

    def test_journal_admission_follows_the_publishing_standby_on_both_backends(self):
        server = (self.server / "data/runtime.zig").read_text()
        mounted = (self.server / "data/quepaxa_table.zig").read_text()
        self.assertIn(
            "tryself.requireArtifactJournalStandbys(req);",
            function_flow(server, "proposeRaftBatchGroupAttempt"),
        )
        self.assertIn(
            "tryself.apply.requireProposalJournalReaders(req);",
            function_flow(mounted, "batchRouted"),
        )
        for check in (
            "requireArtifactJournalStandbys",
            "requireProposalJournalReaders",
        ):
            self.assertIn(
                "requiredArtifactJournalReader(req)orelsereturn;",
                function_flow(server, check),
            )
        self.assertIn(
            "apply_sm.artifact_journal_readers = self.artifactJournalReaders();", server
        )
        self.assertIn(
            "self.hot_standby_cfg.mirrorPrimary()",
            function_flow(server, "hotStandbyPrimaryMirror"),
        )
        self.assertIn("self.config.mirrorPrimary()", server)
        self.ordered(
            function_flow(server, "requiredArtifactJournalReader"),
            "types.requiresOrderedRepairReader(req)",
            "api.ordered_repair_reader",
            "types.requiresModelRotationReader(req)",
            "api.model_rotation_reader",
        )

    def test_guarded_catalog_and_data_authority_require_all_members_at_admission(self):
        # Catalog progression can retry on quorum after admission. A data
        # decoder version alone cannot authorize sealing a producer catalog.
        catalog = (self.server / "metadata/quepaxa_catalog.zig").read_text()
        self.ordered(
            function_flow(catalog, "encodeProposalAt"),
            "if(!std.meta.eql(work,tryself.requireWork(observed)))returnerror.NotLeader;",
            "if(prefix.?!=observed.index)returnerror.PrefixChanged;",
            ".admit_online_merge=>|admission|admission.next.dagDecoderVersion()",
            ".compare_and_set_online_merge=>|update|update.next.dagDecoderVersion()",
            "if(command==.admit_online_mergeanddag_decoder!=null)tryself.peer.requireDecoderVersion(version)",
        )
        apply = (self.server / "metadata/storage/apply_store.zig").read_text()
        validate = function_flow(apply, "validateTransitionCommandDataGroupIds")
        for action in ("admission", "update"):
            self.assertIn(
                f"if({action}.next.guardsVectors()and{action}.work==null)returnerror.InvalidOnlineMergeState;",
                validate,
            )
        table = (self.server / "data/quepaxa_table.zig").read_text()
        all_members = "tryquorum.run(.admission,Peer.requireAllCapabilities,.{self.peer,guarded_vector_capability});"
        self.ordered(
            function_flow(table, "observeMountedMerge"),
            "if(guarded_vectors)" + all_members,
            "if(!capture.token.equals(current))returnerror.ShardWorkChanged;",
            "quorum.run(.admission,Peer.readSnapshot,",
        )
        # The data owner requires one all-voter response for the union of
        # producer seals and catalog effects before admitting a guarded write.
        requirements = (self.server / "data/batch_requirements.zig").read_text()
        self.ordered(
            function_flow(requirements, "installation"),
            "if(!types.installsCatalogEffectProtocol(req,protocol.model_rotation_protocol))returnnull;",
            "returnif(types.installsCatalogEffectProtocol(req,protocol.ordered_repair_protocol)).ordered_repairelse.model_rotation;",
        )
        self.assertIn(
            ".artifact_reader=ArtifactReader.installation(req),",
            function_flow(requirements, "init"),
        )
        self.assertIn(
            "returnBatchRequirements.init(req,required,",
            function_flow(
                (self.server / "data/runtime.zig").read_text(),
                "sharedBatchRequirements",
            ),
        )
        self.ordered(
            function_flow(table, "artifactReaderCapabilities"),
            "returnswitch(reader){",
            ".model_rotation=>model_rotation_capability,",
            ".ordered_repair=>model_rotation_capability|ordered_repair_capability,",
        )
        self.ordered(
            function_flow(table, "requiredWriteCapabilities"),
            "if(req.online_source)|command|if(command==.admitandcommand.admit.guarded_vectors){required|=guarded_vector_capability;};",
            "if(reader)|floor|{required|=artifactReaderCapabilities(floor);",
            "if(floor==.statement_audience){",
            "if(types.requiresOrderedRepairReader(req)){",
            "required|=artifactReaderCapabilities(.ordered_repair);",
            "elseif(types.requiresModelRotationReader(req)){",
            "required|=artifactReaderCapabilities(.model_rotation);",
            "returnrequired;",
        )
        self.ordered(
            function_flow(table, "batchRouted"),
            "if(private_control)|private|{",
            "work_token==null",
            "trymerge_write.validate(req,merge.state,group);",
            "constrequirements=tryruntime.DataServer.sharedBatchRequirements(a,req);",
            "constrequired=requiredWriteCapabilities(req,requirements.artifact_reader);",
            "if(required!=0)tryquorum.run(.admission,Peer.requireAllCapabilities,.{self.peer,required});",
            "tryself.apply.requireProposalJournalReaders(req);",
            ".work_token=work_token,",
            ".control=private_control,",
            "if(!tryself.write_queue.acquire(&waiter))return;",
            "deferself.write_queue.release(self.peer.io);",
            "tryself.write_queue.submit(a,table,waiter.work,self.max_local_batch,self,submitRows);",
        )
        peer = (self.server / "quepaxa/peer.zig").read_text()
        self.assertIn(
            "if(tryself.decoderSupport(required)!=.supported)returnerror.ApplicationDecoderUnavailable;",
            function_flow(peer, "requireDecoderVersion"),
        )
        self.ordered(
            function_flow(peer, "decoderSupport"),
            "for(0..n)|voter|{if(voter!=self.log.local)calls.start(.{self,voter,required,.capability});",
            "varevidence=tryself.probeDecoder(self.log.local,required,.capability);",
            "if(evidence==.incompatible)return.incompatible;",
            "for(1..n)|_|{switch(try(trycalls.next()).reply){",
            ".incompatible=>return.incompatible,",
            ".unavailable=>evidence=.unavailable,",
            ".supported=>{},",
            "returnevidence;",
        )
        self.assertIn(
            "tryself.readQuorumWithLocal(null,required,true)",
            function_flow(peer, "requireAllCapabilities"),
        )
        self.assertIn(
            "returnself.runReadProbes(local_bound,required,all,null,.normal);",
            function_flow(peer, "readQuorumWithLocal"),
        )
        self.assertIn(
            "tryself.runReadProbes(null,required,true,null,.storage);",
            function_flow(peer, "requireStorageReaders"),
        )
        # A recorder bound can be served while apply holds the mutex. Both
        # that path and the locked voter must enforce the full requested mask.
        self.assertIn(
            "if(self.config.read_capabilities&required!=required)returnerror.ReadCapabilityUnavailable;",
            function_flow(peer, "requireReadCapabilities"),
        )
        self.ordered(
            function_flow(peer, "handle"),
            "if(receiver==null)switch(req.message){",
            "if(req.message==.capability_read_probe)tryself.requireReadCapabilities(req.message.capability_read_probe.required);",
            "break:blk.{.read_bound=upper};",
            "tryself.mutex.lock(self.io);",
            ".capability_read_probe=>|request|{tryself.requireReadCapabilities(request.required);",
            "if(self.log.sealed!=null)returnerror.ConfigurationSealed;",
            "break:blk.{.read_bound=tryself.log.readUpperBound()};",
        )
        self.ordered(
            function_flow(peer, "runReadProbes"),
            "if(required!=0){if(local_bound!=null)returnerror.ReadCapabilityUnavailable;",
            "tryself.requireReadCapabilities(required);",
            "if(caller==.storage)",
            "if(upper!=0)break:blkupper;",
            "if(!self.mutex.tryLock())returnerror.ReadUnavailable;",
            "if(self.log.sealed!=null)returnerror.ConfigurationSealed;",
            "tryself.log.readUpperBound()",
            "if(all)nelsen/2+1;",
            "calls.start(.{self,voter,nonce,required,null});",
            "tryself.probe(self.log.local,nonce,required);",
            "if(all)returnerror.ReadCapabilityUnavailableelsecontinue",
            "replies+=1;",
            "if(replies<needed)",
        )

    def test_guarded_ordered_producer_seal_survives_retry_and_final_fence(self):
        guard = (self.storage / "guarded_vector_merge.zig").read_text()
        # Discovery and replicated apply must prove the same eligible pair
        # against the current catalog, including the named producer's config.
        io = (self.storage / "online_merge_io.zig").read_text()
        self.ordered(
            function_flow(io, "transferIndexesAssumeApply"),
            "constout=guardedorelsereturnfalse;",
            'if(!try@import("guarded_vector_merge.zig").supports(alloc,indexes,catalogs.enrichments))returnfalse;',
            "out.*=true;",
        )
        self.ordered(
            function_flow(guard, "supports"),
            "!std.mem.eql(u8,config.names()[0],cfg.name)",
            "if(config.generator!=nullorconfig.dense.embedding_name==null)returnfalse;",
            "trytypes.indexPublicationPolicy(alloc,cfg)!=.atomic",
            "pending.fetchRemove(cfg.name)orelsereturnfalse;",
            "!tryindexes.enrichmentDefinitionsEqual(alloc,entry.value,",
            "returnexternalandgeneratedandpending.count()==0;",
        )
        self.ordered(
            function_flow(guard, "seal"),
            "if(!trysupports(alloc,configs,command.catalogs.enrichments))returnerror.InvalidOnlineSourceCommand;",
            "tryauthority(txn,command.namespace,command.binding)",
            "if(retry)returnrequireCut(txn,active,pin);",
            "tryrequireCut(txn,active,null);",
            "tryobligations.stageSeal(alloc,txn,active,pin);",
        )
        self.ordered(
            function_flow(guard, "authority"),
            "binding.effect_protocol<17oractive.epoch!=binding.epoch",
            "!std.mem.eql(u8,&active.namespace,&namespace)",
            "!std.mem.eql(u8,&active.catalog_digest,&binding.digest)",
        )
        self.ordered(
            function_flow(guard, "requireCut"),
            "tryobligations.requireDrained(txn,active)",
            "tryvalidation.requireComplete(txn,active)",
            "if(!std.meta.eql(state.sealed_attempt,pin))returnerror.ArtifactCatalogDrift;",
        )
        source = (self.storage / "online_source.zig").read_text()
        self.ordered(
            function_flow(source, "admitRetention"),
            "if(!std.meta.eql(ordered.value.command.binding,expected))returnerror.ArtifactCatalogDrift;",
            "if(admission.guarded_vectors){",
            "if(!std.mem.eql(u8,&scope.namespace(),&ordered.value.command.namespace))returnerror.OnlineSourceScopeChanged;",
            ".seal(std.heap.page_allocator,txn,ordered.value.command,scope.pin(),retry)",
            "returnretained.admitWithContextAudiences(",
        )
        self.ordered(
            function_flow(source, "stageWithCatalogCheck"),
            "if(found.progress.guarded_vectors!=command.admit.guarded_vectors)returnerror.OnlineSourceScopeChanged;",
            "tryadmitRetention(txn,command.admit,true)",
            "tryadmitRetention(txn,command.admit,false)",
            ".guarded_vectors=command.admit.guarded_vectors,",
            ".cancelSeal(std.heap.page_allocator,txn,active,progress.pin);",
            "tryretained.release(",
            ".final_fence=>|value|{tryrequireGuard(txn,progress);",
            "progress.phase=.fenced;",
        )
        self.assertIn("tryrequireGuard(txn,progress);", function_flow(source, "status"))
        self.assertIn(
            "tryguard.requireCut(txn,active,progress.pin);",
            function_flow(source, "requireGuard"),
        )

    def test_guarded_finish_requires_ordered_receiver_provenance(self):
        wire = (self.server / "replication/online_merge_write.zig").read_text()
        self.ordered(
            function_flow(wire, "validate"),
            "admit.guarded_vectors!=state.guardsVectors()",
            "if(group!=scope.fence.peer_group_idor",
            "if(req.merge_proof_adoption!=null)returnvalidateProofAdoption(req,state);",
            "!page.source.eql(trystate.sourceIdentity())",
            "page.source.provenance_required!=(tail.finish.adoption_end!=null)",
        )
        self.ordered(
            function_flow(wire, "validateProofAdoption"),
            "state.phase!=.final_tail",
            "!source.provenance_requiredorcommand.transition_id!=state.scope.fence.transition_id",
            "command.attempt.order(state.scope.copy_attempt)!=.eq",
            "!std.mem.eql(u8,&command.source_pin,&source.pin_digest)",
        )
        # Only the receiver's ordered position may publish imported evidence.
        # Bind its proof, adoption receipt and apply marker in one transaction.
        db = (self.storage / "db.zig").read_text()
        adopt = function_flow(db, "applyMergeProofAdoptionBatch")
        self.ordered(
            adopt,
            "opts.ordered_apply_receiptorelsereturnerror.InvalidBatchRequest;",
            "vartxn=tryself.core.store.beginWriteTxn();",
            "trycurrent.matchesStored(&txn)",
            "tryproof_batch.revalidateReceiverCandidate(",
            "tryadoption.Receipt.read(&txn,command,active)==null",
            "tryprovenance.stageAdoptedIndexed(&txn,",
            "trypublication.stageCoverageForSources(preparation_alloc,&txn,active,candidate.adopted.proof.sources,&.{},candidate.coverage);",
            ".term=entry.term,.index=entry.index",
            "}).stage(&txn,command,active);",
            "trytxn.put(marker.key,marker.value);",
            "trytxn.commit();",
        )
        self.assertEqual(adopt.count("txn.commit("), 1)
        self.assertEqual(adopt.count("publication.stageCoverageForSources("), 1)
        commit = (self.storage / "mutation_commit.zig").read_text()
        self.ordered(
            function_flow(
                commit.replace("noinline fn ", "fn "), "batchInternalPreparedOwned"
            ),
            "if(tail==.finishandtail.finish.adoption_end!=null){",
            'try@import("merge_proof_adoption.zig").validateCompletion(&read,progress.value,tail.finish);',
        )

    def test_guarded_rollback_retires_only_displaced_outcomes_with_the_checkpoint(self):
        commit = (self.storage / "mutation_commit.zig").read_text()
        self.ordered(
            function_flow(
                commit.replace("noinline fn ", "fn "), "batchInternalPreparedOwned"
            ),
            "plan.applies_checkpointandreq.merge_checkpoint.?.kind==.rollback",
            'coverage_rollback=try@import("merge_guarded_rollback.zig").prepare(',
            "if(rollback.next!=null)plan.state.phase=.rolling_back;",
            "trycommit_participants.append(rollback.participant());",
        )
        page = (self.storage / "merge_guarded_rollback.zig").read_text()
        self.ordered(
            function_flow(page, "apply"),
            "constpersisted=trycursorValue(txn);",
            "if(!merged.contains(document)orstate.receiver_base_range.contains(document))returnerror.MergeRangeStateMismatch;",
            "if(self.copied)tryself.layout.retire(alloc,txn,document);",
            "tryobligations.withdrawRetained(alloc,txn,active,document);",
            "trytxn.put(cursor_key,next);",
        )


class StorageKeyPolicy(unittest.TestCase):
    def test_quepaxa_compacted_cursor_inherits_protection(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        replica = (root / "data/quepaxa_replica.zig").read_text()
        cursor = (root / "quepaxa/checkpoint.zig").read_text()
        results = (root / "quepaxa/results.zig").read_text()
        observer = results.split("pub const Observer = struct {", 1)[1].split(
            "\n};", 1
        )[0]
        self.assertRegex(observer, r"native_policy:\s*[^=,]+\.NativePolicy,")
        self.assertIn(
            "table.topology_apply_storeorelsereturn.require_protected;",
            function_flow(runtime, "nativePolicy"),
        )
        self.assertIn(
            ".native_policy=nativePolicy(self.table),",
            function_flow(runtime, "observer"),
        )
        opening = function_flow(replica, "openReplica")
        self.assertLess(
            opening.index("options.apply.topology_apply_store!=options.projection"),
            opening.index("TableApply.QuePaxaResults.nativePolicy(options.apply)"),
        )
        self.assertIn(
            "self.checkpoint.openCompactedCursor(dir,log)",
            function_flow(replica, "openCompactedCheckpoint"),
        )
        reopen = function_flow(cursor, "openCompactedCursor")
        self.assertLess(
            reopen.index(".recover,results.observer)"),
            reopen.index("tryreplacement.confirmCompactedVoting(log)"),
        )
        self.assertIn(
            ".native_policy=journal.observer.native_policy,",
            function_flow(cursor, "pinNativeSnapshot"),
        )
        # Offline imports are authenticated separately from ordinary
        # snapshot packages. Both provisioning and cursor retry must consult
        # the same projection observer before opening storage.
        stage = function_flow(replica, "stageRaftImport")
        self.assertLess(
            stage.index("input.authorizedConfig(Log,node,observer)"),
            stage.index("createDirPathPortable("),
        )
        self.assertIn("constobserver=results.observer();", stage)
        self.assertIn("machine.stateMachine(),observer,input)", stage)
        admit = function_flow(cursor, "authorizedConfig")
        self.assertIn("self.plan.nativeLogConfig(", admit)
        self.assertIn("tryobserver.native_policy.check(false);", admit)
        resume = function_flow(cursor, "openRaftImport")
        self.assertLess(
            resume.index(
                "input.authorizedConfig(@TypeOf(log.*),log.config.node,observer)"
            ),
            resume.index("openInternal("),
        )
        for method, protected, boundary in (
            (
                "restoreNativeSnapshot",
                "snapshot.images.protected_native",
                "openInternal",
            ),
            ("openNativeSnapshotFile", "verified.protected_native", "openInternal"),
            ("restoreSnapshot", "false", "restorePackage"),
            ("exportSnapshot", "false", "self.snapshotCut"),
        ):
            with self.subTest(method=method):
                call = function_flow(cursor, method)
                self.assertLess(
                    call.index(f"observer.native_policy.check({protected});"),
                    call.index(boundary + "("),
                )

    def test_retained_checkpoint_reports_require_verified_transfer_and_current_keys(
        self,
    ):
        root = ROOT / "antfly/src"
        shared = (root / "data/storage/managed_apply_snapshot.zig").read_text()
        self.assertNotIn("pub fn verifyBackendTransferKeys(", shared)
        self.assertNotIn("fn verifyTransferKeys(", shared)
        self.assertEqual(
            list(operations(shared, {"verifyBackendTransferKeys"})),
            [
                ("verifyRetained", "verifyBackendTransferKeys"),
                ("verifyReturnTransfer", "verifyBackendTransferKeys"),
                ("verifyDirectoryTransfer", "verifyBackendTransferKeys"),
            ],
        )
        recovery = function_flow(shared, "verifyReturnTransfer")
        self.assertIn("self.verifyBackendTransferKeys(.raft,", recovery)
        self.assertIn(
            ".target=.{.cut=cut,.plan=plan,.receipts=expected_receipts,", recovery
        )
        self.assertIn("keys.primary==nullorkeys.witness==null", recovery)
        self.assertNotIn("returnkeys", recovery)
        inspect = function_flow(shared, "verifyBackendTransferKeys")
        for gate in (
            "input.inspectReturn(a,backend,group,check,index,witness.len!=0)",
            "origin.requirement.require(",
        ):
            self.assertLess(
                inspect.index(gate), inspect.index("keys.native_return=origin.report;")
            )
        self.assertLess(
            inspect.index("tryinput.finish();"), inspect.index("returnkeys;")
        )
        verify = function_flow(shared, "verifyTransfer")
        self.assertIn(
            "if(self.backend==.raftandself.published==null).directoryelse.inventory",
            verify,
        )
        self.assertIn("self.verifyRetained(check,", verify)
        directory = function_flow(shared, "verifyDirectoryTransfer")
        self.assertIn("self.verifyBackendTransferKeys(.raft,", directory)
        self.assertIn(".directory", directory)
        source = function_flow(shared, "verifyReturnSource")
        self.assertLess(
            source.index("self.backend!=.quepaxa"),
            source.index("self.verifyRetained(.source,"),
        )
        verify = function_flow(shared, "verifyRetained")
        self.assertLess(
            verify.index("authority.verifyBackendTransferKeys(self.backend,"),
            verify.index("trytransfer.pin.check(self.io);self.keys=keys;"),
        )
        report = function_flow(shared, "report")
        self.assertLess(
            report.index("tryself.requireStable(rewrapped);"),
            report.index("self.keysorelsereturnnull;"),
        )
        self.assertIn(".transfer_dependencies=keys.descriptors()", report)
        self.assertIn(
            "self.keysorelsereturnnull;", function_flow(shared, "nativeReturn")
        )

        raft = (root / "raft/storage/snapshot_rotation.zig").read_text()
        archive = (root / "data/quepaxa_history_archives.zig").read_text()
        for backend, source, callback in (
            ("raft", raft, "inspect"),
            ("quepaxa", archive, "verify"),
        ):
            with self.subTest(backend=backend):
                self.assertIn(f"RetainedCheckpoint.begin(a, io, .{backend},", source)
                self.assertIn(
                    "tryself.checkpoint.verifyTransfer(",
                    function_flow(source, callback),
                )
                self.assertNotIn("checkpoint.keys", source)

        rotate = function_flow(raft, "run")
        self.assertIn("trycheckpoint.report(false)", rotate)
        self.assertLess(
            rotate.index("trycheckpoint.requireStable(result.changed);"),
            rotate.index("tryDir.rename("),
        )
        self.assertLess(
            rotate.rindex("tryfs.syncDirectoryHandlePortable("),
            rotate.index("trycheckpoint.report(result.changed)"),
        )
        for method in ("verifyCompaction", "audit"):
            with self.subTest(method=method):
                call = function_flow(archive, method)
                self.assertLess(
                    call.index("trycheckpoint.report(false)"),
                    call.index("returnstd.json.Stringify.valueAlloc("),
                )
                self.assertIn(".transfer=report,", call)

    def test_raft_snapshot_publication_replay_and_retention_share_the_owner(self):
        root = ROOT / "antfly/src"
        for path, owner, opener, backend, keyring in (
            (
                "wal_replica_state",
                "WalReplicaState",
                "openOwner",
                "wal",
                "self.snapshot_keyring",
            ),
            ("replica_state", "PersistentReplicaState", "init", "file_image", "null"),
        ):
            with self.subTest(backend=backend):
                source = (root / f"raft/storage/{path}.zig").read_text()
                start = source.index(f"pub const {owner} = struct")
                body = source[start : source.index("\n};", start)]
                admission = function_flow(body, opener)
                self.assertLess(
                    admission.index("lockRaftRoot("),
                    admission.index("layout.requireBackend("),
                )
                self.assertLess(
                    admission.index("layout.requireBackend("),
                    admission.index("createDirPathPortable("),
                )
                self.assertIn(f",.{backend});", admission)
                context = function_flow(body, "snapshotDirectory")
                self.assertIn(".path=self.layout.snapshot_dir,", context)
                self.assertIn(f".keyring={keyring}", context)
                calls = "".join(t.value for t in policy_tokens(body))
                for operation in (
                    "publish",
                    "publishBytes",
                    "retain",
                    "verify",
                    "read",
                ):
                    self.assertIn(f".snapshotDirectory().{operation}(", calls)
                # Look for raw calls and references captured as aliases.
                for bypass in (
                    "writeWithReceipt",
                    "writeArtifactWithReceipt",
                    "writeAtomically",
                    "writeArtifactAtomically",
                    "writeArtifact",
                    "writeBytes",
                    "stageArtifact",
                    "retainPublishedWithKeyring",
                    "retainPublished",
                    "readPayload",
                    "readAlloc",
                    "validateReceipt",
                    "validateWithReceipt",
                    "validateReceiptWithManagedDigest",
                ):
                    self.assertNotIn(f"snapshot_payload_store.{bypass}", calls)
        runtime = (root / "data/runtime.zig").read_text()
        retain = function_flow(runtime, "retainSchemaSnapshot")
        self.assertEqual(retain.count("state.snapshotDirectory().pin("), 2)
        self.assertNotIn("target.pin", retain)

    def test_raft_return_checks_protection_before_opening_staging(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        run = function_flow(runtime, "runFromIterator")
        self.assertIn(".stage_native_raft_return=cli.stage_raft_return!=null,", run)
        host = function_flow(runtime, "initFromMetadataApiUrls")
        self.assertLess(
            host.index(
                "if(cfg.stage_native_raft_return)tryreplica_plan.requireRaftReturnStaging();"
            ),
            host.index("if(replica_plan.primary)"),
        )
        projection = function_flow(runtime, "nativeRaftReturnProjection")
        self.assertIn("store.snapshot_transfer_configured", projection)
        self.assertIn("owner.raft_directory_keys", projection)
        for name, boundary in (
            ("stageNativeReturnBundle", "WAL.probeNativeReturnStaging("),
            ("stageNativeReturnBundle", "WAL.initReturningImage("),
            ("stageNativeRaftReturn", "WalReplicaState.stageRaftReturnImage("),
        ):
            body = function_flow(runtime, name)
            self.assertLess(
                body.index(".nativeRaftReturnProjection()"), body.index(boundary)
            )
        wal = (root / "raft/storage/wal_replica_state.zig").read_text()
        stage = function_flow(wal, "stageRaftReturn")
        self.assertLess(
            stage.index("tryapplication.requireRaftReturnStaging();"),
            stage.index("openReturnStaging("),
        )

    def test_protected_return_reuses_the_committed_source_and_receipts(self):
        root = ROOT / "antfly/src"
        mount = (root / "data/quepaxa_table.zig").read_text()
        activation = function_flow(mount, "prepareProtectedCompaction")
        live = activation.index(
            "self.peer.requireDecoderVersion(protected_snapshot_decoder_version)"
        )
        cut = activation.index("self.peer.readBarrier(", live)
        floor = activation.index("projection.raftBatchProtocolVersionForRequest(", cut)
        activated = activation.index(
            "if(!tryneedsProtectedCompactionBarrier(active))returnprefix;", floor
        )
        submit = activation.index(
            "self.peer.submitSlotBoundAfter(prefix,random.int(u64),barrier,"
        )
        self.assertLess(activated, submit)
        self.assertIn("error.PrefixChanged=>continue,", activation[submit:])
        self.assertIn("else=>returnerr,", activation[submit:])
        gate = function_flow(mount, "needsProtectedCompactionBarrier")
        self.assertIn("if(protocol.isQuePaxaDirectoryMarker(active))returnfalse;", gate)
        self.assertIn(
            "if(active>decoder_version)returnerror.WrongHandoffApplication;", gate
        )
        self.assertIn(
            "self.mount.prepareProtectedCompaction(",
            function_flow(
                (root / "data/quepaxa_replica.zig").read_text(),
                "prepareProtectedCompaction",
            ),
        )
        source = (root / "replication/return_source_control.zig").read_text()
        control = function_flow(source, "execute")
        for check in (
            "request.epoch!=cfg.epoch",
            "request.voters,&cfg.members",
            "checkpoint.raftReturnProtected(",
        ):
            self.assertLess(
                control.index(check), control.index("mount.prepareProtectedCompaction(")
            )

        wal = (root / "raft/storage/wal_replica_state.zig").read_text()
        for method, expected in (
            ("stageRaftReturnImage", 2),
            ("initReturningFormat", 3),
        ):
            self.assertEqual(
                expected, function_flow(wal, method).count("plan.receipts_sha256")
            )
        storage = root / "data/storage"
        for filename, method, pin in (
            ("native_return_transfer.zig", "verifyStaged", "&expected_receipts"),
            ("managed_apply_snapshot.zig", "inspectReturn", "&binding.receipts"),
            ("apply_store.zig", "verifyRaftReturnReceipts", "&digest"),
        ):
            with self.subTest(method=method):
                verify = function_flow((storage / filename).read_text(), method)
                self.assertIn("!std.mem.eql(u8,&manifest.digest," + pin + ")", verify)
        handoff = (root / "replication/handoff.zig").read_text()
        self.assertIn(
            "if(self.protected_native)returnprotectedReceiptHash(",
            function_flow(handoff, "receiptHash"),
        )
        self.assertIn(
            "handoff.protectedReceiptHash(",
            function_flow(
                (root / "data/native_return_inventory.zig").read_text(), "verify"
            ),
        )

    def test_protected_return_authenticates_each_owner_before_publication(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        stage = function_flow(runtime, "stageNativeReturnBundle")
        source = stage.index("plan.verifyImage(")
        prepared = stage.index("projection.prepareNativeReturn(")
        provision = stage.index("provider.journalConfig(")
        self.assertLess(source, prepared)
        self.assertLess(prepared, provision)
        self.assertLess(
            stage.index(
                "projection.snapshot_transfer_configured!=plan.protected_native"
            ),
            prepared,
        )
        wal = (root / "raft/storage/wal_replica_state.zig").read_text()
        install = function_flow(wal, "stageRaftReturnImage")
        self.assertLess(
            install.index("plan.verifyImage("), install.index("openReturnStaging(")
        )
        self.assertLess(
            install.index("cfg.wal.directory_keyring==null"),
            install.index("openReturnStaging("),
        )
        # Guard-only retry authenticates the original recipient copy. On a
        # new return the exact ciphertext must be durable before installation.
        resume = install.index("directory.readProtectedIfPresent(")
        initial = install.index("directory.publish(")
        self.assertLess(resume, initial)
        self.assertLess(
            install.index("application.verifyStagedNativeReturn(", resume),
            install.index("application.installRaftReturnImage(", resume),
        )
        self.assertLess(initial, install.rindex("application.installRaftReturnImage("))
        recover = function_flow(wal, "initReturningFormat")
        for check in (
            "verifyStagedNativeReturn(",
            "verifyReturnCheckpoint(",
            "verifyNativeRaftReturn(",
            "verifyRaftReturn(",
        ):
            self.assertLess(
                recover.index(check),
                recover.index("self.cleanupOrphanSnapshotPayloads("),
            )
        transfer = (root / "data/storage/native_return_transfer.zig").read_text()
        derive = function_flow(transfer, "derive")
        self.assertLess(
            derive.index("Verified.open("),
            derive.index("native.prepareRetargetedManaged("),
        )
        operations = (
            "handoff.OrderedReceipts.forProtectedReturn(",
            "&ordered.digest,&plan.receipts_sha256",
            "Verified.open(",
            "native.prepareRetargetedManaged(",
            "trywriteProjection(",
            "trytransfer.write(",
            "limit.written!=transfer.size",
            "trysealed.stream.finish()",
            "authority.sealWitness(",
        )
        positions = [derive.index(step) for step in operations]
        self.assertEqual(positions, sorted(positions))
        self.assertEqual(1, derive.count("std.Io.Writer.Allocating.init("))
        emission = function_flow(
            (root / "data/native_raft_return.zig").read_text(), "appendReceiptControls"
        )
        self.assertNotIn("Allocating", emission)
        self.assertNotIn("dupe(", emission)
        self.assertIn("tryordered.write(writer,writeControl)", emission)
        self.assertEqual(derive.count("authority.transferNativeKeys("), 2)

    def test_native_return_reads_pin_authenticated_files_until_completion(self):
        root = ROOT / "antfly/src"
        inventory = function_flow(
            (root / "data/native_return_inventory.zig").read_text(), "verify"
        )
        shared = (root / "data/native_raft_return.zig").read_text()
        source, consumer = shared.split("pub const Bundle = struct", 1)
        self.assertEqual(function_flow(source, "open").count("Published.openFile("), 1)
        members = function_flow(source, "openMembers")
        self.assertEqual(members.count("Published.openFile("), 2)
        self.assertLess(
            members.index("tryrequireMembers("), members.index("Published.openFile(")
        )
        final = function_flow(source, "requireCurrent")
        for member in ("self.controls", "members.payload", "manifest"):
            self.assertIn(f"try{member}.requireCurrent(io,current)", final)
        stage = function_flow(consumer, "open")
        self.assertLess(
            stage.index("tryentry.validate()"), stage.index("source.openMembers(")
        )
        self.assertLess(
            stage.rindex("BundleSource.read("), stage.index("source.requireCurrent(")
        )
        self.assertIn("source.openMembers(io,true)", inventory)
        self.assertLess(
            inventory.index("checkpoint.verifyReturnSource("),
            inventory.index("source.requireCurrent("),
        )
        store = (root / "raft/storage/snapshot_payload_store.zig").read_text()
        for name, opener, authenticated in (
            ("readProtectedIfPresent", "protected.Open.init(", "opened.body("),
            ("verifyTransferFile", "OpenEnvelope.init(", "stream.finish("),
            ("verifyTransferFile", "OpenEnvelope.init(", "inspectClearEnvelope("),
            ("readDirectoryTransfer", "OpenEnvelope.init(", "wire.finish("),
        ):
            with self.subTest(reader=name):
                flow = function_flow(store, name)
                self.assertLess(flow.index("Published.openFile("), flow.index(opener))
                self.assertLess(flow.index(opener), flow.index(authenticated))
                self.assertLess(
                    flow.index(authenticated), flow.index("published.requireCurrent(")
                )

    def test_returned_raft_snapshot_keeps_the_sealed_witness_on_followers(self):
        root = ROOT / "antfly/src/raft"
        wal = (root / "storage/wal_replica_state.zig").read_text()
        source = function_flow(wal, "storageSnapshot")
        self.assertLess(
            source.index("tryself.publishedSnapshotReceipt("),
            source.index("tryself.snapshotDirectory().readDirectoryTransfer("),
        )
        publication = function_flow(wal, "publishReceivedSnapshot")
        checks = [
            "self.needsWitness()",
            "trywire.decode(snapshot.data)",
            "tryself.cfg.requireDirectoryCapacity(",
            "CheckpointVerifier{.owner=self}",
            ".verifyDirectoryCheckpoint(id,image.len(),image.manifest,&input)",
            "input.bufferedLen()!=0",
            "self.snapshotDirectory().publish(self.alloc,id,image)",
        ]
        offsets = [publication.index(step) for step in checks]
        self.assertEqual(offsets, sorted(offsets))
        self.assertIn("wire.framed(snapshot.data)", publication)
        common = function_flow(wal, "verifyDirectoryCheckpoint")
        self.assertIn("guard.transfer", common)
        self.assertIn("tryadmission.application.verifyReturnCheckpoint(", common)
        self.assertIn("manifest,input,binding.receipts", common)
        self.assertIn(
            "tryself.publishReceivedSnapshot(",
            function_flow(wal, "publishSnapshotPayload"),
        )
        worker = function_flow(wal.split("const AppendTask = struct", 1)[1], "persist")
        self.assertLess(
            worker.index("tryowner.publishReceivedSnapshot("),
            worker.index("owner.wal.append("),
        )
        apply = (root / "state_machine/data.zig").read_text()
        received = function_flow(apply, "applicationSnapshot")
        self.assertIn("Binding.find(self.returns,group)", received)
        self.assertLess(
            received.index("binding.plan.protected_native"),
            received.index("trywire.decode("),
        )
        self.assertIn(
            "if(wire.framed(value.data))returnerror.UnsupportedRaftReturnHost", received
        )
        self.assertIn(
            "provider.cfg.raft_returns", (root / "managed_host.zig").read_text()
        )

    def test_data_directory_enrollment_controls_transfer_with_or_without_wal_keys(self):
        root = ROOT / "antfly/src"
        runtime = (root / "data/runtime.zig").read_text()
        self.assertIn(".raft_directory = replica_plan.raftTransfer()", runtime)
        host = (root / "raft/managed_host.zig").read_text()
        self.assertIn("DirectoryVerifier.init(", host)
        self.assertIn("provider.cfg.directory != null", host)
        provider = (root / "raft/storage/wal_provider.zig").read_text()
        init = function_flow(provider, "ensureState")
        self.assertLess(
            init.index("directory.bind(record.group_id)"),
            init.index("WalReplicaState.initForGroup("),
        )
        wal = (root / "raft/storage/wal_replica_state.zig").read_text()
        mount = function_flow(wal, "initForGroup")
        self.assertLess(
            mount.index("self.directory_admission=admission"),
            mount.index("self.recoverState("),
        )
        self.assertIn(
            "verifyPublishedTransfer(",
            function_flow(wal, "validateDurableSnapshotPayload"),
        )
        self.assertIn("self.directory_admission", function_flow(wal, "needsWitness"))
        self.assertIn("self.needsWitness()", function_flow(wal, "storageSnapshot"))
        publish = function_flow(wal, "publishReceivedSnapshot")
        self.assertLess(
            publish.index(
                ".verifyDirectoryCheckpoint(id,image.len(),image.manifest,&input)"
            ),
            publish.index("self.snapshotDirectory().publish("),
        )
        self.assertIn(
            "tryadmission.verifyDirectoryCheckpoint(",
            function_flow(wal, "verifyDirectoryCheckpoint"),
        )
        prepared = function_flow(wal, "publishPreparedArtifact")
        self.assertLess(
            prepared.index("nativeForManifest("),
            prepared.index("self.snapshotDirectory().publishVerified("),
        )
        payload = (root / "raft/storage/snapshot_payload_store.zig").read_text()
        self.assertIn(
            "stageArtifactImpl(",
            function_flow(payload, "publishVerified"),
        )
        staged = function_flow(payload, "stageArtifactImpl")
        self.assertLess(staged.index("file.sync("), staged.index("verifyTransferFile("))
        self.assertLess(
            staged.index("verifyTransferFile("), staged.index("renamePreserve(")
        )
        adapter = (root / "raft/state_machine/data.zig").read_text()
        apply = function_flow(adapter, "applicationSnapshot")
        self.assertIn("self.protected_directory", apply)
        self.assertIn("trywire.decode(value.data);returnvalue;", apply)
        self.assertNotIn("image.bytes", apply)
        owner = (root / "capi/server_owner.zig").read_text()
        install = function_flow(owner, "prepareStorageSnapshotWithContext")
        self.assertLess(
            install.index("request.raft_context!=null"),
            install.index("openDirectoryTransfer("),
        )
        gate = function_flow(
            (root / "data/storage/apply_store.zig").read_text(), "openDirectoryTransfer"
        )
        for step in ("staged_return", "wire.decode(", "Image.requireNative("):
            self.assertIn(step, gate)

    def test_raft_boot_reads_metadata_and_only_published_cuts_prune_replay(self):
        raft = ROOT.parent / "lib/raft/src"
        for name in ("log", "raft"):
            with self.subTest(name=name):
                init = function_flow((raft / f"core/{name}.zig").read_text(), "init")
                self.assertIn("storage.snapshotMetadata(", init)
                self.assertNotIn("storage.snapshot(", init)
        for name in ("replica_state", "wal_replica_state"):
            body = (ROOT / f"antfly/src/raft/storage/{name}.zig").read_text()
            self.assertIn(".snapshot_metadata = storageSnapshotMetadata", body)
            reader = function_flow(body, "storageSnapshotMetadata")
            self.assertIn("publishedSnapshotReceipt(", reader)
            self.assertNotIn(".readDirectoryTransfer(", reader)
        runtime = (raft / "runtime/multi_raft.zig").read_text()
        self.assertEqual(runtime.count("self.finishSnapshotCompaction("), 2)
        self.assertEqual(runtime.count(".compactAppliedLogTo("), 1)
        committed = function_flow(runtime, "finishSnapshotCompaction")
        self.assertLess(
            committed.index("trygrp.compactAppliedLogTo(completed.compact_index)"),
            committed.index("machine.snapshotCompacted("),
        )
        app = (ROOT / "antfly/src/data/storage/apply_store.zig").read_text()
        prepared = function_flow(app, "prepareSnapshotAt")
        self.assertNotIn("pruneReplay", prepared)
        self.assertNotIn("drainReplayPage(", prepared)
        cleanup = function_flow(app, "pruneReplayPage")
        self.assertNotIn(".scanPrefix(", cleanup)
        self.assertIn("ReplayHistoryPage", cleanup)
        self.assertIn("store.putBatch(", cleanup)

    def test_returned_wal_keeps_approved_membership_through_ingress_and_reopen(self):
        root = ROOT / "antfly/src/raft"
        host = (root / "host.zig").read_text()
        for entry in ("step", "drainInboundMessages"):
            with self.subTest(entry=entry):
                flow = function_flow(host, entry)
                self.assertLess(
                    flow.index("self.dropReturnedMessage("),
                    flow.index("self.runtime_host.step"),
                )
        self.assertIn(
            "guard.roster.admitsInbound(", function_flow(host, "dropReturnedMessage")
        )

        wal = (root / "storage/wal_replica_state.zig").read_text()
        for method, check, effect in (
            ("beginReady", "guard.roster.requireReady(", "self.async_enabled=true"),
            (
                "persistReadyInternal",
                "guard.roster.requireReady(",
                "self.stats.persist_ready_calls+=",
            ),
            (
                "beginCompactSnapshot",
                "self.requireReturnSnapshot(",
                "self.alloc.create(",
            ),
            (
                "compactSnapshot",
                "self.requireReturnSnapshot(",
                "self.publishSnapshotPayload(",
            ),
            (
                "compactSnapshotArtifact",
                "self.requireReturnSnapshot(",
                "self.publishPreparedArtifact(",
            ),
            ("initReturningFormat", "self.pinReturn(", "self.recoverRecords("),
        ):
            with self.subTest(method=method):
                flow = function_flow(wal, method)
                self.assertLess(flow.index(check), flow.index(effect))
        replay = function_flow(wal, "load")
        self.assertIn("guard.roster.requireReady(", replay)
        for field in ("conf_state", "snapshot_state", "entries_state.items"):
            self.assertIn("self.store." + field, replay)
        self.assertIn("guard.roster.matches(", function_flow(wal, "setConfState"))

    def test_handoff_and_online_voter_share_the_journal_owner(self):
        server = ROOT / "antfly/src"
        storage = server / "raft/storage"
        provider = (storage / "wal_provider.zig").read_text()
        self.assertIn("self.journalConfig(", function_flow(provider, "ensureState"))
        self.assertIn(
            "self.cfg.state.forNode(self.cfg.node_wal,",
            function_flow(provider, "journalConfig"),
        )
        stage = function_flow(
            (server / "data/runtime.zig").read_text(), "stageNativeReturnBundle"
        )
        binding = stage.index("constjournal=tryprovider.journalConfig(")
        for call in (
            "WAL.probeNativeReturnStaging",
            "apply.stageNativeRaftReturn",
            "WAL.initReturningImage",
        ):
            start = stage.index(call + "(")
            self.assertLess(binding, start)
            self.assertIn(",journal,", stage[start : stage.index(")", start)])
        wal = (storage / "wal_replica_state.zig").read_text()
        self.assertIn(
            "trycfg.forHandoff(.recover)", function_flow(wal, "prepareHandoff")
        )
        self.assertIn(
            "trycfg.forHandoff(.provision)", function_flow(wal, "openReturnStaging")
        )
        for name in ("initReturning", "initReturningImage"):
            self.assertIn(",.recover);", function_flow(wal, name))
        self.assertIn("keys.create_if_missing=false", function_flow(wal, "forHandoff"))

    def test_split_vectors_use_the_ordered_owner_for_both_consensus_engines(self):
        codec = ROOT / "antfly-embedded/src/api/batch_internal.zig"
        source = codec.read_text().replace("noinline fn ", "fn ")
        decode = function_flow(source, "parseBatchTransitions")
        private = decode.split('root.get("_split_replication")', 1)[1]
        self.assertLess(
            private.index(
                "if(!allow_internalorvalue!=.object)returnerror.InvalidBatchRequest;"
            ),
            private.index("out.split_vectors="),
        )
        self.assertIn(
            "if((operation==.bootstrap_vectors)!=(out.split_vectors!=null))returnerror.InvalidBatchRequest;",
            private,
        )
        self.assertIn(
            "trydb_types.SplitReplicationContext.embeddings.validate(alloc,out.req.writes,replication.vectors);",
            function_flow(source, "finishBatchRequest"),
        )
        data = ROOT / "antfly/src/data"
        runtime = (data / "runtime.zig").read_text()
        page = function_flow(runtime, "splitBootstrapPage")
        self.assertLess(
            page.index("storeRootActivatedVersion()"),
            page.index("leaseReplicatedTransitionOwner("),
        )
        self.assertIn(
            "leaseReplicatedTransitionOwner(replication.source_group_id,contract,.source,.exact)",
            page,
        )
        self.assertLess(
            page.index("trysplit.validate("), page.index("page.vectors=rows")
        )
        for sender, binding in (
            (
                "replicateSplitDocumentPage",
                "contract.table_name,page,.{.writes=writes,",
            ),
            ("sendDocuments", ".replication=page,.writes=writes"),
        ):
            flow = function_flow(runtime, sender)
            self.assertLess(flow.index(".splitBootstrapPage("), flow.index(binding))

        raft = function_flow(runtime, "loadSplitRaftDestinationDescriptor")
        quepaxa = function_flow(
            (data / "quepaxa_table.zig").read_text(), "writeSplitDestination"
        )
        for flow in (raft, quepaxa):
            self.assertLess(
                flow.index(".linearizableSnapshot("),
                flow.index("requireSplitVectorReaders(snapshot,"),
            )
            self.assertLess(
                flow.index("requireSplitVectorReaders(snapshot,"),
                flow.index(".loadSplitDestinationDescriptor("),
            )
        self.assertIn(
            "replicated_req.split_replication=replication;",
            function_flow(runtime, "replicateSplitDestinationBatch"),
        )
        self.assertIn("proposal,required,time,descriptor.view()", quepaxa)

    def test_split_candidates_inherit_primary_storage_and_source_authority(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        split = (db / "split_embeddings.zig").read_text()
        # A candidate is an inert, version-bound primary row. A separate
        # file would need its own envelope, inventory and retirement path.
        self.assertEqual(list(operations(split)), [])
        capture = function_flow(split, "capture")
        self.assertLess(
            capture.index("if(!permitted(parsed.artifact_name))continue;"),
            capture.index("txn.getOwnedScoped(a,key)"),
        )
        self.assertLess(
            capture.index("payload.Reference.forArtifact(key,exact)"),
            capture.index("result.append("),
        )
        validation = function_flow(split, "validate")
        self.assertIn("!permitted(owner.artifact_name)", validation)
        self.assertIn("!std.meta.eql(digest,row.source)", validation)
        self.assertIn("!transferable(metadata)", validation)
        enrich = (db / "enrichment/enrichment_runtime.zig").read_text()
        for policy in (
            function_flow(split, "permitted"),
            function_flow(enrich, "permitsEmbeddingCarry"),
        ):
            self.assertIn("!privacy.isManagedArtifactName(name)", policy)
            self.assertIn("privacy.consumerPolicyVersion(name)==null", policy)

        mutation = (db / "mutation_commit.zig").read_text()
        commit = function_flow(
            mutation.replace("noinline fn ", "fn "), "batchInternalPreparedOwned"
        )
        flow = commit.split("if(replication.operation==.bootstrap_vectors)", 1)[1]
        admission = flow.index(
            "embeddings.validate(preparation_alloc,effective_req.writes,replication.vectors)"
        )
        self.assertLess(flow.index("opts.ordered_apply_receipt==null"), admission)
        self.assertLess(flow.index("error.DocIdentityNamespaceMismatch"), admission)
        self.assertLess(
            flow.index("byteRange().contains(write.key)"),
            flow.index(".embeddings.candidateValue("),
        )
        self.assertIn(
            'write_buffers.store_writes.append(S.ownerField(self,"alloc").*,.{'
            ".key=trycandidate_alloc.dupe(u8,&key),"
            ".value=trytypes.SplitReplicationContext.embeddings.candidateValue("
            "candidate_alloc,replication,row.source,version,row.value)",
            flow[admission:],
        )
        carry = function_flow(enrich, "carryProducerArtifact")
        steps = [
            "runtime.store.beginRead()",
            "readSplitBootstrapMarker(&read)",
            "read.get(&candidate)",
            "candidateVector(bytes,marker,token.source.content_digest,token.source.timestamp)",
            "embeddingOutputCarriesForward(runtime.alloc,request,vector,source_hash)",
            "enqueueProducerArtifact(runtime,token,key,vector)",
        ]
        positions = [carry.index(step) for step in steps]
        self.assertEqual(positions, sorted(positions))
        publish = function_flow((db / "db.zig").read_text(), "stageMetadata")
        self.assertLess(
            publish.index(
                "stageArtifactRevisions(alloc,txn,guard.command,guard.position)"
            ),
            publish.index("trytxn.delete(&key)"),
        )

    def test_standalone_workflow_stores_share_the_mounted_session_policy(self):
        source = (ROOT / "antfly/src/standalone/runtime.zig").read_text()
        run = function_flow(source, "runFromIterator")
        self.assertIn(
            'keyringPath("ANTFLY_STANDALONE_WORKFLOW_KEYRING")orelselite_file_keyring',
            run,
        )
        self.assertIn(".session_directory_key=workflows.key(null)", run)
        for name, role in (
            ("restore_job_backend", ".restore"),
            ("research_job_backend", ".research"),
            ("incoming_graph_route_backend", ".incoming_graph"),
            ("session_backend", "null"),
        ):
            statement = run.split(f"var{name}:", 1)[1].split(";", 1)[0]
            self.assertIn(f".directory_key=workflows.key({role})", statement)

    def test_catalog_workflow_mount_inherits_local_projection(self):
        metadata = ROOT / "antfly/src/metadata"
        for name, selector in (
            ("server.zig", "MetadataProjection.inheritCatalog(&projection,"),
            ("quepaxa_hosted_catalog.zig", "bindLocalProjection(&projection,"),
        ):
            src = (metadata / name).read_text()
            self.assertIn(selector, src)
            self.assertIn(".projection_key = projection.directory_keyring,", src)
        hosted = (metadata / "hosted_catalog.zig").read_text()
        create = function_flow(hosted, "create")
        self.assertLess(
            create.index("inheritWorkflowMount(a,&cfg,options.projection_key)"),
            create.index("ApiHttpServer.initWithConfig("),
        )
        mount = function_flow(hosted, "inheritWorkflowMount")
        self.assertIn("WorkflowMount.initReplica(a,binding)", mount)
        self.assertIn("cfg.session_directory_key=mount.root()", mount)
        drain = function_flow(hosted, "drain")
        self.assertLess(
            drain.index("self.server.deinit()"), drain.index("mount.deinit()")
        )

    def test_gateway_job_ids_share_the_distributed_allocator(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        init = function_flow(server, "initWithRequestAllocatorAndOwners")
        for name in ("artifact_reprocess", "repair"):
            config = init.split(f".{name}_job_store={name}_jobs.Store.init(", 1)[1]
            self.assertIn(
                ".issuer_seed=if(cfg.deployment_mode==.distributed)"
                '@import("workflow_storage.zig").issuerSeed(api_io)elsenull',
                config.split("}),", 1)[0],
            )
            jobs = (api / f"{name}_jobs.zig").read_text()
            self.assertIn(
                "workflow.reserveJobId(&self.next_job_id,self.cfg.issuer_seed)",
                function_flow(jobs, "reserveJobId"),
            )

    def test_api_workflow_paths_inherit_session_mount(self):
        api = ROOT / "antfly/src/api"
        server = (api / "http_server.zig").read_text()
        contract = (api / "server_contract.zig").read_text()
        self.assertIn(
            "pub const ApiHttpServerConfig = server_contract.ApiHttpServerConfig;",
            server,
        )
        self.assertIn(
            ".session=self.session_directory_key",
            function_flow(contract, "workflowStorage"),
        )
        init = function_flow(server, "initWithConfigInto")
        for role in (
            "join",
            "artifact_reprocess",
            "document",
            "research",
            "retrieval",
            "repair",
            "restore",
        ):
            self.assertEqual(
                init.count(f"cfg.workflowStorage().open(alloc,.{role},"), 1
            )
        self.assertIn(
            "artifact_reprocess_job_store.configureNodeDirectory(dir,cfg.workflowStorage())",
            init,
        )
        self.assertIn(
            "repair_job_store.borrowIssuer(server.artifact_reprocess_job_store.node.?)",
            init,
        )
        jobs = (api / "artifact_reprocess_jobs.zig").read_text()
        repairs = (api / "repair_jobs.zig").read_text()
        storage = (api / "workflow_storage.zig").read_text()
        lazy = function_flow(jobs, "ensureStoreLocked")
        self.assertIn("node.ensureOpen()", lazy)
        self.assertIn("issuer.ensureOpen()", function_flow(repairs, "reserveJobId"))
        self.assertIn(
            "self.attachLocked(opened)", function_flow(repairs, "borrowIssuer")
        )
        self.assertIn(
            "self.storage.open(self.alloc,.artifact_reprocess,self.path)",
            function_flow(storage, "ensureOpen"),
        )
        self.assertNotIn("OpenedStore.open(", lazy)
        self.assertIn("cfg.workflowStorage().documents(alloc,path)", init)
        self.assertIn(
            "self.cfg.workflowStorage().open(self.alloc,.restore,",
            function_flow(server, "attachRestoreJobStorePath"),
        )
        self.assertNotIn("OpenedStore.open(", init)
        self.assertNotIn("FsStore.init(", init)
        cold = function_flow(jobs, "configureNodeDirectory")
        self.assertIn("workflow.IssuerJournal.create(self.alloc,dir,storage)", cold)
        self.assertIn(
            "storage.reopenIfPresent(a,.artifact_reprocess,path)",
            function_flow(storage, "create"),
        )
        self.assertIn(
            "self.openDirectory(a,role,path,true)", function_flow(storage, "open")
        )
        self.assertIn(
            "self.openDirectory(a,role,path,false)",
            function_flow(storage, "reopenIfPresent"),
        )
        mount = function_flow(storage, "openDirectory")
        self.assertIn("role.owner(managed.owner)", mount)
        self.assertIn(
            "DocStore.open(a,path_z,.{.directory_key=key,.create_if_missing=create_if_missing})",
            mount,
        )
        docs = function_flow(storage, "documents")
        self.assertIn(
            "self.sessionorelsereturnFsStore.openDirectory(a,path,.plaintext,", docs
        )
        self.assertIn("Role.document.owner(key.owner)", docs)
        self.assertIn(
            ".managed=.{.io=key.io,.config=.{.provider=key.provider,.owner=&owner}",
            docs,
        )
        artifacts = api.parent / "serverless/artifacts"
        filesystem = (artifacts / "fs_store.zig").read_text()
        for helper in ("init", "initExisting", "initExistingWithInventory"):
            self.assertIn(
                'if(!@import("builtin").is_test)@compileError(',
                function_flow(filesystem, helper),
            )
        admission = function_flow(filesystem, "openDirectory")
        managed = admission.split(".managed=>", 1)[1].split(".provider_inventory=>", 1)[
            0
        ]
        self.assertLess(
            managed.index("if(mode==.existing)returnerr"),
            managed.index("returncreateProtected("),
        )
        self.assertIn("returnopenProtected(", managed)
        self.assertNotIn("openWithoutKey(", managed)
        self.assertEqual(admission.count("openWithoutKey("), 2)
        clear = function_flow(filesystem, "openWithoutKey")
        self.assertIn("protected.marker,protected.lock_name", clear)
        self.assertLess(
            clear.index("returnerror.ArtifactKeyRequired"),
            clear.index("returninitPaths("),
        )
        mounted = function_flow(filesystem, "openProtected")
        self.assertLess(
            mounted.index("protected.Mount.open("),
            mounted.index("returninitPaths(alloc,root_dir,inventory,mount)"),
        )
        for file in api.glob("*_jobs.zig"):
            self.assertNotIn(
                "DocStore.open(", file.read_text().split('test "')[0], file
            )
        join = (api / "distributed_join.zig").read_text()
        self.assertIn(
            "cfg.storage.open(alloc,.join,path)", function_flow(join, "initWithStore")
        )

    def test_managed_lite_requires_confirmed_enrollment_on_every_open(self):
        embedded = ROOT / "antfly-embedded/src"
        documents = (embedded / "storage/lite/protected_documents.zig").read_text()
        mount = function_flow(documents, "mount")
        self.assertLess(
            mount.index("s.config.enrollment!=.confirmed"),
            mount.index("db.Connection.openWithOptions("),
        )
        self.assertIn("getCatalogRecordAlloc(s.alloc,enrollment_record)", mount)
        tables = (embedded / "capi/protected_tables.zig").read_text()
        retired = function_flow(tables, "verifiedRetiredPath")
        self.assertEqual(retired.count("openRecordedFile("), 1)
        self.assertIn("EnrollmentReceipt.expectedForEmbedded(", retired)
        backup = (embedded / "capi/database_backup.zig").read_text()
        verify = function_flow(backup, "verifyManagedChildren")
        self.assertIn("desc.enrolled_file_idorelsereturn", verify)
        self.assertNotIn(".enrolled_file_id=", verify)

    def test_rewrap_and_retirement_verify_the_held_image_before_commit(self):
        embedded = ROOT / "antfly-embedded/src"
        api = embedded / "capi"
        cutover = function_flow((api / "tables.zig").read_text(), "rewrapProtected")
        # Verification must not open an idle, sealed predecessor as a
        # writer. Closing that writer can checkpoint the retained image.
        mount = cutover.index("protected.openRecordedFile(")
        self.assertLess(cutover.index("step.matchPending("), mount)
        self.assertLess(mount, cutover.index("copyRewrappedFileWithWork("))
        self.assertIn(
            "cold_source=sealed_sourceand!canceland!handle.protected_owners.contains(id)",
            cutover,
        )
        self.assertIn("deferif(cold_source)owner.close()", cutover)
        self.assertIn("if(!cold_source){handle.protected_owners.getPtr(id)", cutover)
        readonly = function_flow(
            (api / "protected_tables.zig").read_text(), "openRecordedFile"
        )
        self.assertIn("ColumnTable.open(a,io,path,cfg,definition,true)", readonly)
        self.assertIn("Table.open(a,io,path,cfg,true)", readonly)
        self.assertIn(
            "job.verified_envelope_sha256!=nullorstep.verified_successor!=null", cutover
        )
        signature = cutover.index("job.verified_envelope_sha256=envelope")
        self.assertLess(
            cutover.index("table.verifyFileIntegrity(secret,work)"), signature
        )
        self.assertLess(signature, cutover.index("job.published=true"))
        self.assertIn("work.check();tryreplaceProtection(handle,id,next)", cutover)
        retired = (api / "protected_tables.zig").read_text()
        recovered = function_flow(retired, "verifiedRetiredPath")
        self.assertIn("table.verifyFileIntegrity(secret,work)", recovered)
        remove = function_flow(retired, "reclaimAuthorizedGeneration")
        self.assertLess(
            remove.index("verifiedRetiredPath("), remove.rindex("work.check()")
        )
        self.assertLess(
            remove.rindex("work.check()"),
            remove.index("native.reclaimRetiredDataFile("),
        )
        storage = (embedded / "storage/lite/protected_documents.zig").read_text()
        verify = function_flow(storage, "verifyFileIntegrity")
        self.assertIn("work.cancellation()", verify)
        self.assertIn("checkWithCancel(", verify)
        self.assertIn("!checked.valid", verify)

    def test_recovery_commands_use_shared_native_verifiers(self):
        scripts = ROOT.parents[1] / "scripts"
        paths = [*scripts.glob("*.py"), *(scripts / "recovery").rglob("*.py")]
        owners = {
            "rewrap-directory-primary": "recovery/envelope_rotation.py",
            "verify-manifest": "recovery/repository.py",
        }
        commands = {command: [] for command in owners}
        consumers = set()
        for path in paths:
            if path.name.startswith("test_"):
                continue
            source = path.read_text()
            if not any(
                name in source for name in (*owners, "verify_native_repository")
            ):
                continue
            relative = path.relative_to(scripts).as_posix()
            calls = set()
            for node in ast.walk(ast.parse(source)):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    for command in owners:
                        if command in node.value:
                            commands[command].append(relative)
                if isinstance(node, ast.Call):
                    if isinstance(node.func, ast.Name):
                        calls.add(node.func.id)
                    elif isinstance(node.func, ast.Attribute):
                        calls.add(node.func.attr)
            if "verify_native_repository" in calls:
                consumers.add(relative)
                with self.subTest(consumer=relative):
                    self.assertTrue({"native_authorities", "pin_executable"} <= calls)
        for command, owner in owners.items():
            with self.subTest(command=command):
                self.assertEqual(commands[command], [owner])
        self.assertTrue(
            {"stage_native_recovery.py", "verify_retained_backup_keys.py"} <= consumers
        )

    def test_offline_rewrap_logged_stores_share_locked_reconciliation(self):
        scripts = ROOT.parents[1] / "scripts"
        for path in scripts.glob("rewrap_stopped_*.py"):
            # Primary rotations additionally handle unlogged frozen generations.
            if path.name == "rewrap_stopped_voter.py":
                continue
            with self.subTest(command=path.name):
                module = ast.parse(path.read_text())
                shared = {
                    name.name
                    for node in module.body
                    if isinstance(node, ast.ImportFrom)
                    and node.module == "recovery.stopped_rotation"
                    for name in node.names
                }
                # Snapshot files have their own atomic replacement protocol.
                snapshot = path.name == "rewrap_stopped_raft_snapshots.py"
                check = "approved_plan" if snapshot else "reconcile_logged"
                self.assertTrue({"run_locked", check} <= shared)
                calls = [
                    node.func.id
                    for node in ast.walk(module)
                    if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
                ]
                self.assertEqual(calls.count("run_locked"), 1)
                self.assertEqual(calls.count(check), 1)
                if snapshot:
                    for required in (
                        "raft_snapshot_command",
                        "match_raft_snapshot",
                        "transfer_descriptors",
                        "collect",
                    ):
                        self.assertEqual(calls.count(required), 1)
                self.assertNotIn("rewrap", calls)

    def test_shared_recovery_modules_do_not_import_verifier_commands(self):
        package = ROOT.parents[1] / "scripts/recovery"
        direct = []
        commands = [
            "rewrap_stopped_consensus.py",
            "rewrap_stopped_raft_snapshots.py",
            "rewrap_stopped_metadata.py",
            "rewrap_stopped_voter.py",
            "stage_native_recovery.py",
            "verify_artifact_recovery.py",
            "verify_aws_storage_encryption.py",
            "verify_gcp_disk_retirement.py",
            "verify_gcs_backup_recovery.py",
            "verify_gcs_native_copies.py",
            "verify_gcs_retirement.py",
            "verify_key_retirement_evidence.py",
            "verify_local_backup_recovery.py",
            "verify_retained_backup_keys.py",
        ]
        paths = [*package.rglob("*.py"), *(package.parent / name for name in commands)]
        for path in paths:
            for node in ast.walk(ast.parse(path.read_text())):
                if isinstance(node, ast.Import):
                    modules = [alias.name for alias in node.names]
                elif isinstance(node, ast.ImportFrom):
                    modules = [node.module or ""]
                    if node.module in (None, "scripts"):
                        modules.extend(alias.name for alias in node.names)
                else:
                    continue
                for module in modules:
                    if module.split(".")[-1].startswith("verify_"):
                        direct.append((path.name, module))
        self.assertEqual(direct, [])

    def test_vector_repair_access_stays_with_primary_rebuild(self):
        # A reader, backup, or retirement verifier must reject an incomplete
        # projection even when its sequence and record count look current.
        methods = {"decodeForRepairAlloc", "openRepairWriter", "requirePrimaryRebuild"}
        calls = []
        for root in (ROOT, ROOT.parent / "lib"):
            for path in root.rglob("*.zig"):
                if ".zig-cache" in path.parts or "zig-out" in path.parts:
                    continue
                source = path.read_text()
                if not any(method in source for method in methods):
                    continue
                calls.extend(
                    (path.relative_to(ROOT.parent).as_posix(), fn, method)
                    for fn, method in operations(source, methods)
                    if method in methods
                )
        storage = "pkg/antfly-embedded/src/storage/"
        store = storage + "vector_block_store.zig"
        manager = storage + "db/catalog/index_manager.zig"
        build = "ensureVectorBlockBaseForEntryAtAppliedSequenceWithEncoding"
        self.assertCountEqual(
            calls,
            [
                (store, "requirePrimaryRebuild", "decodeForRepairAlloc"),
                (store, "openInternalWithState", "decodeForRepairAlloc"),
                (manager, "invalidateVectorBlockProjection", "requirePrimaryRebuild"),
                (manager, build, "openRepairWriter"),
                (manager, build, "openRepairWriter"),
            ],
        )

    def test_retirement_inventory_tracks_native_index_formats(self):
        """New native scopes and wire kinds need a retirement decision in CI."""
        scripts = ROOT.parents[1] / "scripts"
        registry = {}
        for path in ("recovery/retained_inventory.py", "recovery/index_controls.py"):
            for stmt in ast.parse((scripts / path).read_text()).body:
                if isinstance(stmt, ast.Assign) and isinstance(
                    stmt.value, (ast.Tuple, ast.Dict)
                ):
                    name = stmt.targets[0]
                    if isinstance(name, ast.Name) and name.id in {
                        "WAL_CONTROLS",
                        "MANIFEST_KINDS",
                        "INDEX_ARTIFACT_KINDS",
                        "INDEX_LSM_SCOPES",
                        "CONTROL_SEGMENT_KINDS",
                    }:
                        registry[name.id] = ast.literal_eval(stmt.value)

        src = ROOT / "antfly-embedded/src"
        wal = (src / "storage/lsm_backend/wal.zig").read_text()
        controls = wal.split("pub const control_files =", 1)[1].split("};", 1)[0]
        names = []
        for token in tokens(controls.split("{", 1)[1]):
            if token.value != ",":
                literal = wal.split(f"const {token.value} = ", 1)[1].split(";", 1)[0]
                names.append(ast.literal_eval(literal))
        self.assertCountEqual(names, registry["WAL_CONTROLS"])
        backup = (src / "common/backup_files.zig").read_text()
        # An audit must authenticate the same store marker as normal open.
        self.assertIn("tryverifyRunMarker(", function_flow(wal, "admitForOpen"))
        self.assertIn(
            "trydirectory_wal.verifyRunMarker(",
            function_flow(backup, "verifyDirectoryManifestArtifact"),
        )
        protected_kinds = {
            spec[0] for spec in registry["WAL_CONTROLS"].values() if spec
        }
        self.assertEqual(
            protected_kinds,
            {name for name in registry["MANIFEST_KINDS"] if name.startswith("wal_")}
            - {"wal_protection"},
        )
        self.assertEqual(
            {name for name, spec in registry["WAL_CONTROLS"].items() if not spec},
            {"replay-main.segments", "replay.segments"},
        )
        verify = function_flow(backup, "verifyDirectoryManifestArtifact")
        self.assertIn("trycontrol.verify(&artifact.protection,raw)", verify)
        for name in protected_kinds:
            self.assertIn("." + name, verify)
        replay = function_flow(wal, "iterateReplayStreaming")
        self.assertIn("if(protection)|key|tryprotectedReplayStart(", replay)
        self.assertIn(
            "trycipher.openHeader(", function_flow(wal, "protectedReplayStart")
        )
        bindings = (src / "storage/lsm_backend/wal_cipher.zig").read_text()
        for owner, key in (
            ("DirectoryManifestArtifact", "MANIFEST_KINDS"),
            ("DirectoryIndexArtifact", "INDEX_ARTIFACT_KINDS"),
            ("DirectoryIndexWal", "CONTROL_SEGMENT_KINDS"),
            ("IndexLsmScope", "INDEX_LSM_SCOPES"),
        ):
            with self.subTest(owner=owner):
                if owner == "IndexLsmScope":
                    source = bindings.split("pub const IndexLsmScope =", 1)[1]
                else:
                    source = backup.split(f"pub const {owner} = struct", 1)[1].split(
                        "pub const Kind =", 1
                    )[1]
                names = []
                for token in tokens(source):
                    if token.value in ("pub", "}"):
                        break
                    if token.value not in ("enum", "{", ","):
                        names.append(token.value)
                self.assertCountEqual(names, registry[key])

    def test_online_source_storage_inherits_the_mount(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        # Publication, both ends of transfer, and online replay share the
        # logical byte view. Verification sidecars need the same protection.
        for file, function, operation in (
            ("source_pin", "preparePublication", "verifySourceCertificateReader("),
            ("source_artifact_transfer", "read", ".reader().readAt("),
            ("source_artifact_transfer", "receive", ".append(chunk.data)"),
            ("source_artifact_transfer", "finish", "stepReader("),
            ("online_merge_snapshot", "executeJson", "ObjectReader.openReader("),
        ):
            with self.subTest(file=file, function=function):
                body = function_flow((db / f"{file}.zig").read_text(), function)
                start = body.index("Artifact.init(")
                end = body.index(operation, start)
                self.assertIn(".storageMount()", body[start:end])
                self.assertIn(".pin()", body[start:end])
                if "stepReader(" in body:
                    self.assertIn(".verifierKey()", body[body.index("stepReader(") :])
                self.assertNotIn("file.writePositionalAll(", body)
                self.assertNotIn("file.writer(", body)

    def test_resuming_transfer_validates_existing_staging_before_publication(self):
        storage = ROOT / "antfly-embedded/src/storage"
        native = (storage / "db/native_backup.zig").read_text()
        for name in ("copyArtifact", "copyLeasedPrefixDurable", "writeFileDurable"):
            body = function_flow(native, name)
            self.assertLess(
                body.index("snapshot_files.createFile("), body.index(".writer(")
            )
        reopen = function_flow(native, "reopenStagingFile")
        self.assertNotIn("createFile(", reopen)
        self.assertLess(
            reopen.index(".follow_symlinks=false"),
            reopen.index("snapshot_files.stagingSize("),
        )
        self.assertLess(
            reopen.index("snapshot_files.stagingSize("), reopen.index("returnfile;")
        )
        verifier = function_flow(
            (storage / "portable_source_verifier.zig").read_text(), "stepReader"
        )
        self.assertLess(
            verifier.index("if(state.version!=version)"),
            verifier.index("snapshot_files.createFile("),
        )
        self.assertIn("elsetrynative.reopenStagingFile(io,index_path)", verifier)
        finish = function_flow(
            (storage / "db/source_artifact_transfer.zig").read_text(), "finish"
        )
        for path in ("staging", "artifact"):
            self.assertLess(
                finish.index(f"backup.reopenStagingFile(lease.io,{path})"),
                finish.index("stepReader("),
            )
        self.assertLess(
            finish.index("if(!renamed)try"), finish.index("named.inode!=stat.inode")
        )
        self.assertLess(
            finish.index("named.inode!=stat.inode"),
            finish.index("backup.writeFileDurable("),
        )

    def test_new_dependency_reports_use_shared_descriptor_writer(self):
        operations = Counter()
        for package in ("antfly", "antfly-embedded"):
            for path in (ROOT / package / "src").rglob("*.zig"):
                operations.update(
                    (path.relative_to(ROOT).as_posix(), op)
                    for op in dependency_report_operations(path.read_text())
                )
        # Flat and compound reports must share the descriptor serializer.
        self.assertEqual(
            operations,
            {
                (
                    "antfly-embedded/src/common/secret_record.zig",
                    "manual JSON field",
                ): 2,
                # Internal Verification projects the registered identity.
                # Only the shared descriptor writer may serialize it.
                (
                    "antfly-embedded/src/storage/encrypted_backup.zig",
                    "unpaired cipher and key ID",
                ): 1,
            },
        )
        codec = (ROOT / "antfly-embedded/src/storage/encrypted_backup.zig").read_text()
        project = function_flow(codec, "fromVerified")
        self.assertIn("tryheader.registration.value.register(alloc)", project)
        self.assertIn(".wrapping_key_id=registration.value.key_id,", project)
        self.assertIn(".envelope_cipher=registration.value.cipher,", project)
        verify = function_flow(codec, "verifiedFor")
        self.assertIn("constactual=self.registration.value;", verify)
        self.assertIn("actual.identity.eql(expected)", verify)
        self.assertIn("actual.cipher!=self.envelope_cipher", verify)
        self.assertIn("actual.key_id,self.wrapping_key_id", verify)

    def test_private_restore_inherits_destination_durability(self):
        lite = ROOT / "antfly-embedded/src/storage/lite"
        flow = function_flow(
            (lite / "portable_restore.zig").read_text(), "importStagedIntoLiteDb"
        )
        self.assertIn(".no_sync=lite_backend.native_docstore.?.file.no_sync,", flow)
        self.assertNotIn("skip_barriers=", flow)
        # Require review before another owner can opt out of barriers.
        assignments = {}
        for path in lite.rglob("*.zig"):
            source = path.read_text()
            if "skip_barriers" in source:
                words = [t.value for t in tokens(source)]
                count = sum(
                    words[i : i + 3] == ["skip_barriers", "=", "true"]
                    for i, word in enumerate(words)
                    if word == "skip_barriers"
                )
                if count:
                    assignments[path.relative_to(lite).as_posix()] = count
        self.assertEqual(assignments, {})

    def test_ordered_publication_distinguishes_writer_contention_from_plan_refresh(
        self,
    ):
        root = ROOT / "antfly/src"
        adapter = (root / "storage/server_db_adapter.zig").read_text()
        source = (root / "api/kernel_owner_source.zig").read_text()
        types = (ROOT / "antfly-embedded/src/storage/db/types.zig").read_text()
        self.assertIn(
            "returnreq.group_source!=nullorappliesArtifactPublication(req);",
            function_flow(types, "needsApplyCatalogRefresh"),
        )
        self.assertIn(
            "returnnormalizeOrderedBatchApplyError(err,&req)",
            function_flow(adapter, "applyOrdered"),
        )
        self.assertIn(
            "normalizeOrderedBatchApplyError(err,if(rows)|r|&r.reqelsenull)",
            function_flow(
                (root / "capi/server_owner.zig").read_text(),
                "storageOwnerStatementAtRaftEntry",
            ),
        )
        normalize = function_flow(adapter, "normalizeOrderedBatchApplyError")
        self.assertIn(
            "if(err==error.StorageOwnerAdmissionPendingandreq!=nulland"
            "types.needsApplyCatalogRefresh(req.?.*))returnerr;",
            normalize[: normalize.index("returnnormalizeOrderedApplyError(err)")],
        )
        for method, request in (
            ("applyPreparedRowEntry", "req"),
            ("applyDecodedStatementAtRaftEntry", "r.req"),
        ):
            dispatch = function_flow(source, method)
            self.assertEqual(dispatch.count("self.deferForApplyCatalog("), 1)
            self.assertIn(
                f"if(self.deferForApplyCatalog(err,{request},lease.entry,", dispatch
            )
        decision = function_flow(source, "deferForApplyCatalog")
        self.assertIn(
            "error.StorageOwnerAdmissionPending=>if(db_types.needsApplyCatalogRefresh(req))"
            "error.RaftApplyWriterUnavailableelsereturnnull,",
            decision,
        )
        self.assertIn("else=>returnnull,", decision)
        self.assertEqual(decision.count("self.refreshApplyCatalog("), 1)
        self.assertIn(
            "self.refreshApplyCatalog(owner,descriptor,position);returnretry;", decision
        )
        self.assertIn(
            "self.admitApplyOwner(owner.group_id,owner.table_name,descriptor,.refresh,position)",
            function_flow(source, "refreshApplyCatalog"),
        )

    def test_complete_image_admission_cannot_use_metadata_only_scans(self):
        storage = ROOT / "antfly-embedded/src/storage"
        identity = (storage / "db/doc_identity.zig").read_text()
        self.assertIn(
            "validatePrimaryDocumentCoverageAndGenerationAlloc(alloc,store,null)",
            function_flow(identity, "validatePrimaryDocumentCanonicalCoverageAlloc"),
        )
        coverage = function_flow(
            identity, "validatePrimaryDocumentCoverageAndGenerationAlloc"
        )
        self.assertIn("sink.visit(sink.context,row.key,row.value)", coverage)
        self.assertIn(
            "if(observer==null)cursor.setVerifiedKeys()",
            coverage[: coverage.index("cursor.seekAtOrAfter(")],
        )
        for unsafe in ("setKeysOnly", "setLengthOnly", "openPhysicalKeyCursorAdapter"):
            self.assertNotIn(unsafe, coverage)
        # New verifying adapters need payload corruption tests. An absent
        # optional method keeps the normal resolving cursor and its full reads.
        adapters = {}
        for path in storage.rglob("*.zig"):
            source = path.read_text()
            if "fn setVerifiedKeys" in source:
                adapters[path.relative_to(storage).as_posix()] = source.count(
                    "fn setVerifiedKeys"
                )
        self.assertEqual(adapters, {"backend_erased.zig": 2, "lite/docstore.zig": 1})
        lite = (storage / "lite/docstore.zig").read_text()
        self.assertIn("verifyDocumentValue(", function_flow(lite, "readValue"))
        self.assertIn(
            "verifyValuePagesAtCheckpoint(", function_flow(lite, "resolveMerged")
        )

    def test_keyring_reader_owns_buffers_before_read_or_decode(self):
        source = (ROOT / "antfly-embedded/src/common/secret_keyring.zig").read_text()
        load = function_flow(source, "load")
        # Escapes and an interrupted read can both allocate copies before
        # a Config exists. The chunk owner must predate the first allocation.
        cleanup = load.index("errdeferarena.deinit()")
        self.assertLess(load.index(".scratch.erasingArena(&self.alloc)"), cleanup)
        read = load.index("readFileAlloc(self.io,self.path,scratch,")
        parse = load.index("record_reader.parseFromSliceLeaky(Config,scratch,raw,")
        self.assertLess(cleanup, read)
        self.assertLess(read, parse)
        self.assertLess(parse, load.index(".arena=arena,"))
        loaded = source.split("const Loaded = struct", 1)[1]
        self.assertIn("self.arena.deinit()", function_flow(loaded, "deinit"))

    def test_released_secret_reader_is_not_a_storage_envelope_codec(self):
        common = ROOT / "antfly-embedded/src/common"
        record = (common / "secret_record.zig").read_text()
        encode = function_flow(record, "encode")
        self.assertLess(
            encode.index(
                "if(wrapped.cipher!=.aes256_gcm)returnerror.UnsupportedVersion;"
            ),
            encode.index("Aes.encrypt("),
        )
        self.assertIn("out[4..6],aes_version,", encode)
        self.assertIn("out[6..8],aes_algorithm,", encode)
        self.assertNotIn("Legacy.encrypt(", encode)
        wrap = function_flow((common / "secret_keyring.zig").read_text(), "wrap")
        self.assertIn("Aes.encrypt(", wrap)
        self.assertNotIn("XChaCha.encrypt(", wrap)
        # Reject an older envelope before consulting the key provider.
        unlock = function_flow(record, "unlock")
        self.assertIn(
            "constview=trydecode(encoded);"
            "if(view.cipher!=.aes256_gcm)returnerror.UnsupportedVersion;",
            unlock,
        )
        self.assertLess(unlock.index("view.cipher!="), unlock.index("authenticate("))
        # Published AFSE v1 credentials still pass through authenticated open.
        self.assertIn(
            "tryauthenticate(provider,expected,record,result.bytes);",
            function_flow(record, "open"),
        )
        self.assertIn(
            ".xchacha20_poly1305=>Legacy.decrypt(",
            function_flow(record, "authenticate"),
        )

    def test_retained_scans_consume_authenticated_dependencies(self):
        storage = ROOT / "antfly/src/raft/storage"
        physical = (storage / "retained_physical_generation.zig").read_text()
        scan = function_flow(physical, "auditSnapshot")
        self.assertIn("cohort.verifyRetained(", scan)
        self.assertIn("cohort.Snapshot.roles", scan)
        self.assertNotIn("std.json.", scan)
        retained = (storage / "retained_dependency.zig").read_text()
        writer = function_flow(retained, "jsonStringify")
        self.assertIn("descriptor.writeIdentity(writer)", writer)
        secret = (ROOT / "antfly-embedded/src/common/secret_record.zig").read_text()
        self.assertIn(
            "descriptor.writeIdentity(stream)", function_flow(secret, "writeReport")
        )
        identity = function_flow(secret, "writeIdentity")
        descriptor = function_flow(secret, "writeDependency")
        self.assertIn("self.writeDependency(stream)", identity)
        self.assertIn('objectField("key_dependency")', descriptor)
        self.assertIn('objectField("wrapping_key_id")', identity)
        for writer in (descriptor, identity):
            self.assertEqual(
                list(dependency_report_operations(writer)), ["manual JSON field"]
            )
        archive = (
            ROOT / "antfly/src/metadata/managed_successor_archive.zig"
        ).read_text()
        member = archive.split("const Manifest = struct", 1)[1]
        self.assertIn(
            "self.dependency.writeDependency(writer)",
            function_flow(member, "jsonStringify"),
        )

    def test_nested_dependencies_cannot_cover_a_sibling_report(self):
        source = """
        test "fixture" { try stream.objectField("wrapping_key_id"); }
        const report = .{
            .first = .{ .key_dependency = dep.describe(.file) },
            .second = .{ .wrapping_key_id = id, .envelope_cipher = cipher },
        };
        try stream.objectField("key_dependency");
        """
        self.assertEqual(
            list(dependency_report_operations(source)),
            [
                "descriptor initializer",
                "unpaired cipher and key ID",
                "manual JSON field",
            ],
        )

    def test_transported_primaries_share_read_only_journal_policy(self):
        # These sources have no live journal. Raft can select the new journal
        # only after repair has materialized the destination generation.
        server = ROOT / "antfly/src"
        methods = {"inspectTransportedPrimary", "change_journal_backend"}
        restore = (server / "storage/restore_owner.zig").read_text()
        receiver = (server / "raft/storage/native_snapshot_receiver.zig").read_text()
        self.assertEqual(
            list(operations(restore, methods)),
            [("transportedDecoderOptions", "inspectTransportedPrimary")],
        )
        for owner in ("openSourceDecoder", "testReleasedDecoderCuts"):
            self.assertIn(
                "transportedDecoderOptions(env,", function_flow(restore, owner)
            )
        self.assertEqual(
            list(
                operations(
                    receiver, methods | {"repairVerifiedPrimarySnapshotWithKeys"}
                )
            ),
            [
                ("prepareStream", "inspectTransportedPrimary"),
                ("prepareStream", "repairVerifiedPrimarySnapshotWithKeys"),
                ("prepareStream", "change_journal_backend"),
            ],
        )

    def test_native_receive_finishes_both_streams_before_rewrite_and_publication(self):
        server = ROOT / "antfly/src"
        owner = (server / "capi/server_owner.zig").read_text()
        for name in (
            "prepareQuePaxaEnrollmentSnapshot",
            "prepareStorageSnapshotWithContext",
        ):
            admission = function_flow(owner, name)
            self.assertIn(".openNativeTransfer(", admission)
            self.assertNotIn(".openRetainedSnapshotForInstall(", admission)
        install = function_flow(owner, "prepareNativeStorageSnapshotWithContext")
        self.assertLess(
            install.index("snapshot_receiver.prepareStream("),
            install.index("transfer.installStaged("),
        )
        self.assertLess(
            install.index("tryalloc.create(StorageSnapshot)"),
            install.index("transfer.installStaged("),
        )
        self.assertIn(".finish=NativePrimaryStage.seal", install)
        primary = owner.split("const NativePrimaryStage = struct", 1)[1]
        seal = function_flow(primary, "seal")
        self.assertLess(seal.index("self.close()"), seal.index("tryself.staged.seal()"))
        store = (server / "data/storage/apply_store.zig").read_text()
        transfer = store.split("pub const NativeTransfer = struct", 1)[1]
        publish = function_flow(transfer, "installStaged")
        self.assertLess(
            publish.index("tryself.reader.verifiedProjection()"),
            publish.index("self.owner.installSnapshotState("),
        )
        self.assertIn(".seal=seal", publish)
        apply = function_flow(store, "installSnapshotState")
        self.assertLess(apply.index("trystaged.seal()"), apply.rindex("tryseal.run()"))
        self.assertLess(
            apply.rindex("tryseal.run()"), apply.index("trystaged.publish()")
        )
        source = (server / "data/storage/managed_apply_snapshot.zig").read_text()
        reader = source.split("pub const NativeInput = struct", 1)[1]
        begin = function_flow(reader, "begin")
        self.assertIn("codec.Opener.initScoped(", begin)
        self.assertIn("admission.retained.requirePayload(", begin)
        self.assertNotIn("authority.open(", begin)
        self.assertNotIn("alloc(u8,wire.len)", begin)
        finish = function_flow(reader, "finish")
        for gate in (
            "self.consumed!=self.size",
            "self.expected_digest",
            "tryself.source.finish()",
        ):
            self.assertLess(finish.index(gate), finish.index("self.phase=.verified"))
        wire = (server / "raft/storage/native_snapshot.zig").read_text()
        cursor = wire.split("fn Cursor(", 1)[1]
        footer = function_flow(cursor, "finish")
        self.assertLess(
            footer.index("std.mem.eql(u8,&digest,&footer)"),
            footer.index("tryself.input.finish(digest)"),
        )
        receiver = (server / "raft/storage/native_snapshot_receiver.zig").read_text()
        materialize = function_flow(receiver, "materialize")
        self.assertNotIn("rewriteCut(", receiver)
        self.assertIn(".destination=managed.destination", materialize)
        self.assertLess(
            materialize.index("trywire.extractStream("),
            materialize.index("tryadoptEnrollment("),
        )
        self.assertIn(".enrollment=managed.destination", materialize)
        self.assertNotIn("extractForEnrollment(", wire)
        checkpoint = function_flow(wire, "extractCheckpoint")
        self.assertLess(
            checkpoint.index("enrollment=tryenrollManifest("),
            checkpoint.index("fs.createFilePortable("),
        )
        self.assertIn("trytarget.writeRun(", checkpoint)
        self.assertLess(
            checkpoint.index("enrollment=tryreadManagedControls("),
            checkpoint.index("fs.createFilePortable("),
        )
        managed = function_flow(wire, "readManagedControls")
        for role in ("manifest", "envelope"):
            self.assertLess(
                managed.index(f"readManagedControl(alloc,cursor,.{role},"),
                managed.index("StreamingEnrollment.initManagedControl("),
            )
        retarget = function_flow(wire, "retargetCheckpoint")
        prepare = function_flow(
            wire.split("const RetargetCheckpoint = struct", 1)[1], "prepare"
        )
        self.assertIn("tryreadManagedControls(", prepare)
        self.assertEqual(
            2,
            function_flow(wire, "prepareRetargetedManaged").count(
                "RetargetCheckpoint.prepare("
            ),
        )
        self.assertNotIn("readManagedControls(", retarget)
        self.assertLess(
            retarget.index("cursor.overall.update("), retarget.index("tryemitBytes(")
        )
        self.assertLess(
            retarget.index("trytarget.writeRun("), retarget.index("trytarget.finish()")
        )
        output = function_flow(
            wire.split("pub const ManagedRetarget = struct", 1)[1], "write"
        )
        self.assertIn("deferself.release()", output)
        self.assertEqual(2, output.count("tryretargetCheckpoint("))
        self.assertLess(
            output.index("trycursor.finish()"), output.index("tryout.writeAll(&digest)")
        )
        self.assertIn("if(protection!=.direct)", checkpoint)
        controls = function_flow(wire, "writeEnrolledControls")
        self.assertLess(
            controls.index("trytarget.finish()"),
            controls.index("file.writeStreamingAll("),
        )

    def test_storage_reader_lifetime_extends_through_physical_reclamation(self):
        storage = ROOT / "antfly-embedded/src/storage"
        doc = (storage / "docstore.zig").read_text()
        txn = doc.split("pub const Txn = struct {", 1)[1]
        for method, physical in (
            ("beginReadTxnWithBlockCacheAdmission", "self.revalidateAdoptedState("),
            ("beginProbeTxnWithBlockCacheAdmission", "self.revalidateAdoptedState("),
            ("beginCurrentScanTxn", "self.lockPayloadPolicy("),
            ("beginReplayLaneScanTxn", "self.hasReplayEntries("),
            ("forkRead", "parent.forkRead("),
        ):
            with self.subTest(method=method):
                body = function_flow(doc, method)
                self.assertLess(
                    body.index("acquirePortableImportReader("), body.index(physical)
                )
                self.assertLess(
                    body.index("releasePortableImportReader("), body.index(physical)
                )
                self.assertIn("portable_import_reader_owner=", body)
        abort = function_flow(txn, "abort")
        self.assertIn(
            "deferif(reader_owner)|owner|owner.releasePortableImportReader()", abort
        )
        self.assertLess(abort.index("session.release()"), abort.index("read.abort()"))
        self.assertLess(
            abort.index("probe.abort()"), abort.index("releaseRowHeapProbe(")
        )
        close = function_flow(doc, "close")
        self.assertLess(
            close.index("drainReadersForClose("), close.index("runtime_store.deinit(")
        )
        fence = function_flow(doc, "drainReadersForClose")
        self.assertLess(
            fence.index("fetchOr(portable_import_publication_bit,"),
            fence.index("waitForReaders("),
        )
        core = (storage / "db/core.zig").read_text()
        drain = function_flow(core, "drainPrimaryReadersForClose")
        self.assertLess(
            drain.index("releaseTextCuts("), drain.index("store.drainReadersForClose(")
        )
        for owner, method in (
            ("OpenedCoreResources", "deinit"),
            ("DBCore", "deinitWithProgress"),
        ):
            body = function_flow(
                core.split(f"pub const {owner} = struct", 1)[1], method
            )
            self.assertLess(
                body.index("drainPrimaryReadersForClose("),
                body.index("self.index_manager.deinit"),
            )

    def test_published_graph_reads_pin_before_access_and_recheck_delivery(self):
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        cut = db.split("const GraphReadCut = struct", 1)[1]
        capture = function_flow(cut, "open")
        self.assertLess(
            capture.index("database.core.store.beginStatementRead(database,.retain)"),
            capture.index("trydatabase.requireNativeRestoreServing("),
        )
        for check in (
            "errdeferprimary.abort()",
            "trydatabase.requireNativeRestoreServing(&primary)",
            "checkExternalReadAdmission(&primary)",
            "currentIdentityReadGenerationForRequest(requested)",
            "trydatabase.requireStatementWindow(window)",
        ):
            self.assertIn(check, capture)
        close = function_flow(cut, "deinit")
        self.assertIn("self.primary.abort()", close)
        edges = function_flow(cut, "edges")
        self.assertEqual(1, edges.count("entry.apply_mutex.tryLock()"))
        self.assertEqual(1, edges.count("entry.apply_mutex.unlock()"))
        self.assertLess(
            edges.index("deferentry.apply_mutex.unlock()"),
            edges.index("if(!self.published)"),
        )
        self.assertLess(
            edges.index("entry.apply_mutex.tryLock()"),
            edges.index("source.requireProjection(&self.primary,entry)"),
        )
        self.assertLess(
            edges.index("source.requireProjection(&self.primary,entry)"),
            edges.rindex("beginEdgeReadContextWithProof("),
        )
        source = db.split("const GraphSourceCut = struct", 1)[1]
        head = function_flow(source, "capture")
        self.assertIn("lastReplaySequenceFromTxn(read,0)", head)
        self.assertLess(
            head.index(
                "sharedReplayLane())return.{.sequence=sequence,"
                ".graph_sequence=sequence,.shared_lane=true}"
            ),
            head.index("replayLatestSequenceKey("),
        )
        checkpoint = function_flow(source, "requireProjection")
        for check in (
            "loadProjectionCheckpointTxn(read,entry.config.name)",
            "self.shared_laneandcheckpoint.applied_sequence<self.sequenceand"
            "trydocstore_mod.DocStore.replayHintRecordBetweenAtCut(read,.graph,"
            "checkpoint.applied_sequence,self.sequence)==false)"
            "checkpoint.applied_sequenceelseself.graph_sequence",
            "checkpoint.status!=.clean",
            "checkpoint.config_hash!=types.indexConfigHash(entry.config)",
            "checkpoint.applied_sequence<graph_sequence",
            "checkpoint.applied_sequence>self.sequence",
            ".graph_sequence=graph_sequence",
        ):
            self.assertIn(check, checkpoint)
        statement = function_flow(db, "captureRelationalStatementSnapshotLocal")
        self.assertLess(
            statement.index("source.?.requireProjection(&read,entry)"),
            statement.index(".source_graph_sequence=checkpoint.graph_sequence"),
        )
        for method, operation in (
            ("graphEdgesForInternalRead", "readGraphEdgesInContext("),
            (
                "graphHasIncomingEdgesForInternalReadBoundedAt",
                "paired.hasIncomingEdgesManyAllocBoundedAt(",
            ),
            ("traverseEdges", "traverseWithEdgeReader("),
            ("getEdges", "paired.read.collectAt("),
            ("findShortestPathWithOptions", "findShortestPathWithEdgeReader("),
            ("findKShortestPathsWithOptions", "findKShortestPathsWithEdgeReader("),
        ):
            with self.subTest(method=method):
                body = function_flow(db, method)
                lease, release = "enterRawRead()", "defercut.deinit()"
                if method == "graphEdgesForInternalRead":
                    lease = "beginRawGraphReadLease()"
                    release = "deferif(cut)|*held|held.deinit()"
                    plan = body.index(
                        "validateGraphEdgesTensorAccessPath(alloc,request)"
                    )
                    self.assertLess(body.index(lease), plan)
                    self.assertLess(
                        plan, body.index("lockApplySharedForGraphReadControlled(")
                    )
                    self.assertLess(
                        body.index("validateIndexFence("),
                        body.index("GraphReadCut.open("),
                    )
                    self.assertLess(
                        body.index("requireRecordedContextAudience("),
                        body.index("GraphReadCut.open("),
                    )
                    self.assertLess(
                        body.index("retainGraphReadOwner("), body.index("cut.?.edges(")
                    )
                    self.assertLess(body.index("cut.?.edges("), body.index(operation))
                    self.assertLess(
                        body.index(operation), body.rindex("tryrequest.checkActive()")
                    )
                self.assertLess(body.index(lease), body.index("GraphReadCut.open("))
                self.assertLess(body.index(release), body.index(operation))
                self.assertLess(
                    body.index(operation), body.rindex("row_policy_lease.check")
                )
        hydrate = function_flow(db, "graphHydrateKeysForInternalRead")
        self.assertLess(
            hydrate.index("GraphReadCut.open("),
            hydrate.index("filterGraphKeysWithOrdinalsAlloc("),
        )
        self.assertLess(
            hydrate.index("projectOwnedStoredBytesForSearch("),
            hydrate.index("tryraw_graph.check()"),
        )
        for method, operation, final in (
            (
                "executeNamedGraphQueries",
                "executeGraphQueriesWithSets(",
                "tryrow_policy_lease.checkCurrent()",
            ),
            ("searchGraph", "finishGraphSearch(", "tryraw_graph.check()"),
        ):
            body = function_flow(db, method)
            retain = (
                "SnapshotRetention.capture(self)"
                if method == "executeNamedGraphQueries"
                else "tryself.beginRawGraphReadLease("
            )
            self.assertLess(body.index(retain), body.index(operation))
            self.assertLess(body.index(operation), body.index(final))

    def test_dense_profile_fallback_rechecks_projection_policy(self):
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        acquire = function_flow(db, "beginGuarded")
        self.assertIn("privacy.requirePublished(db,alloc,req)", acquire)
        self.assertIn("trydb.lockApplySharedControlled(", acquire)
        self.assertIn(
            "lockSharedControlled(req.cancellation,req.execution_deadline_ns)",
            function_flow(db, "beginDenseSearchAccess"),
        )
        deliver = function_flow(db, "checkGuardedDelivery")
        self.assertIn("self.guarded.work.access==.published", deliver)
        self.assertIn("requireUnprotectedPrimary(self.guarded.work.db,", deliver)
        cypher = function_flow(db, "searchCypherCut")
        self.assertLess(
            cypher.index("tryread.checkGuardedDelivery(alloc);"),
            cypher.rindex("tryControl.check(&control);"),
        )
        for route in (
            "executeAdmittedDenseProfile",
            "executeAdmittedDenseRequest",
            "searchCypherCut",
        ):
            with self.subTest(route=route):
                flow = function_flow(db, route)
                self.assertLess(
                    flow.index("SearchReadTransaction.beginGuarded("),
                    flow.index("tryread.checkGuardedDelivery(alloc);"),
                )
                self.assertNotIn("self.beginDenseSearchAccess(", flow)

    def test_named_vector_delivery_binds_captured_and_current_audiences(self):
        storage = ROOT / "antfly-embedded/src/storage/db"
        db = (storage / "db.zig").read_text()
        projection = function_flow(db, "namedVectorProjection")
        self.assertIn(
            "req.recorded_context_audienceorelsereturnerror.Forbidden", projection
        )
        self.assertIn(
            "trydb_query_projection.requireProjectionAudience(req.fields,audience)",
            projection,
        )
        self.assertIn("field.len!=prefix.len+name.len", projection)
        pinned = function_flow(db, "requirePinnedEmbeddingProjection")
        for check in (
            "if(entry.memberBacked())returnerror.UnsupportedQueryRequest",
            "entry.embedding_names.len!=1orpins.len!=1orreq.dense_queries.len!=1",
            "if(entry.external)entry.config.nameelseentry.embedding_names[0]",
            "if(!std.mem.eql(u8,name,producer))continue",
            "if(matched)returnerror.UnsupportedQueryRequest",
            "if(!matched)returnerror.UnsupportedQueryRequest",
        ):
            self.assertIn(check, pinned)
        capture = function_flow(db, "captureRankedStatement")
        self.assertIn("constvector_only=fence!=nullandhybrid", capture)
        self.assertIn(
            "constnamed_vectors=vector_onlyandtrynamedVectorProjection(req)", capture
        )
        self.assertNotIn("req.recorded_context_audience=null", capture)
        self.assertLess(
            capture.index(
                "tryself.requireRankedAudience(req,&input.reader,input.pins,"
            ),
            capture.index("tryrequirePinnedEmbeddingProjection(req,input.pins)"),
        )
        self.assertLess(
            capture.index("tryrequirePinnedEmbeddingProjection(req,input.pins)"),
            capture.index("input.reader.request.defer_stored_projection=false"),
        )
        self.assertLess(
            capture.index("tryself.requireRankedAudience(req,&reader,vectors,"),
            capture.index("tryself.bindStatementFence(&reader,held_fence)"),
        )
        captured = function_flow(db, "requireRankedAudience")
        self.assertIn("req.recorded_context_audienceorelsereturn", captured)
        self.assertIn(
            "tryself.requirePublicationAudienceAt(&reader.txn,audience)", captured
        )
        self.assertIn(
            "for(vectors)|*pin|{trydb_query_search.checkSearchRequestDeadline(req);"
            "tryself.requirePublicationAudienceAt(trypin.documentReadTxn(),audience);}",
            captured,
        )
        delivery = function_flow(db, "validateDelivery")
        self.assertLess(
            delivery.index(
                "trystatement.reader.db.requireRecordedContextAudience(audience)"
            ),
            delivery.index("trystatement.checkPrimaryAuthority("),
        )
        self.assertNotIn("check_primary_policy", db)
        self.assertIn(".vector_only=true", capture)
        ranked = function_flow(db, "executeRankedStatement")
        self.assertLess(
            ranked.index("tryexternalizeSearchResultArtifactIds(a,&result);"),
            ranked.index("trystatement.validateDelivery(a);"),
        )
        dense = function_flow(db, "admitDenseStatement")
        page = dense.split("self.captureDenseStatement(", 1)[1].split(
            "})orelsereturnnull;", 1
        )[1]
        checked = page.index("requireUnprotectedPrimary(self,scratch.allocator())")
        self.assertLess(page.index("errdeferpage.result.deinit();"), checked)
        self.assertLess(checked, page.index("returnpage;"))
        privacy = function_flow(db, "checkPrimaryAuthority")
        self.assertIn("trystatement.validateCurrent();constprivacy=", privacy)
        self.assertIn(
            "tryprivacy.requireExpected(arena,version,tryprivacy.capture(statement.reader.db,arena))",
            privacy,
        )
        self.assertIn(
            "elsetryprivacy.requireUnprotectedPrimary(statement.reader.db,arena);"
            "trystatement.validateCurrent();",
            privacy,
        )
        stamp = function_flow(db, "stampResult")
        self.assertLess(
            stamp.index("reported!=reader.generation"),
            stamp.index("result.identity_read_generation=reader.generation"),
        )

    def test_ordered_statement_routes_do_not_replicate_local_cache_epochs(self):
        data = ROOT / "antfly/src/data"
        entries = (data / "statement_entry.zig").read_text()
        bind = function_flow(entries, "fromMount")
        self.assertIn(
            "ordered.lsm_root_generation=local.api_local_query_contract.backend_current_root_generation",
            bind,
        )
        self.assertIn(".mount_generation=observed.lsm_root_generation", bind)
        self.assertIn(
            "route.mount_generation=null", function_flow(entries, "admissionDigest")
        )
        self.assertIn(
            "self.mountedDescriptor()", function_flow(entries, "catalogDigest")
        )
        self.assertIn(
            "parseOwnerControl(", function_flow(entries, "encodeOwnerControl")
        )
        for backend in ("runtime", "quepaxa_table"):
            with self.subTest(backend=backend):
                src = (data / f"{backend}.zig").read_text()
                self.assertIn("Target.fromMount(", src)
                self.assertNotRegex(
                    src,
                    r"\.Target(?:\s*=\s*\.)?\s*\{[^{}]*\.descriptor\s*=\s*[\w?.]+\.view\(\)",
                )
        owner = (ROOT / "antfly/src/api/kernel_owner_source.zig").read_text()
        descriptor = function_flow(owner, "statementApplyDescriptor")
        self.assertLess(
            descriptor.index(
                "if(route.lsm_root_generation!=table_reads.backend_current_root_generation)"
                "returnerror.InvalidTimelineOwner;"
            ),
            descriptor.index(
                "local_descriptor.lsm_root_generation=self.visibleRootGeneration(group)"
            ),
        )
        for method in (
            "verifyStatementPredecessor",
            "installStatementAtOrderedEntry",
            "applyDecodedStatementAtRaftEntry",
        ):
            self.assertIn(
                "self.statementApplyDescriptor(", function_flow(owner, method)
            )

    def test_only_a_pinned_statement_can_cross_one_sealed_quepaxa_mount(self):
        src = ROOT / "antfly/src"
        routed = (
            (src / "api/kernel_owner_source.zig")
            .read_text()
            .split("const RoutedStatementSnapshot = struct", 1)[1]
        )
        check = function_flow(routed, "checkPosition")
        self.assertIn("table_catalog.AdmissionCancellation", check)
        self.assertIn("route.admission_cancellation=token;", check)
        self.assertNotIn("returnself.owner.validateDelivery();", check)
        self.assertEqual(4, check.count("returnfinishAuthority(self,token,until);"))
        delivery = function_flow(routed, "finishAuthority")
        self.assertLess(
            delivery.index("trytoken.check();"),
            delivery.index("tryself.owner.validateDelivery();"),
        )
        self.assertIn("returnerror.DeadlineExceeded", delivery)
        self.assertIn(
            "if(@TypeOf(self)==*RoutedStatementSnapshotandposition==.prefixand"
            "proof.quepaxa!=null)barrier.vtable.validate_retained_statementelsenull",
            check,
        )
        self.assertLess(
            check.index("self.source.validateRoutedRead("),
            check.index("if(retained_statement)"),
        )
        table = (src / "data/quepaxa_table.zig").read_text()
        for method in ("validateFrozen", "validateRetained"):
            with self.subTest(method=method):
                flow = function_flow(table, method)
                self.assertIn("cut.mount_generation!=entry.generation", flow)
                self.assertNotIn("validate_predecessor", flow)

        seal = function_flow(
            (src / "data/quepaxa_replica.zig").read_text(), "quiesceSealedApplication"
        )
        self.assertLess(
            seal.index("self.log.prefixHash(cut.cut.index)"),
            seal.index("registration.application.unmountSealed("),
        )
        admits = function_flow(
            table.split("const SealedMount = struct", 1)[1], "admits"
        )
        for condition in (
            "self.generation==generation-1",
            "cut.mount_generation==self.generation",
            "cut.configuration==self.epoch",
            "std.meta.eql(cut.incarnation,self.incarnation)",
            "proof.applied_index>=self.floor",
            "proof.applied_index<self.seal.index",
        ):
            self.assertIn(condition, admits)
        validate = function_flow(table, "validateRetainedStatement")
        self.assertLess(
            validate.index("!predecessor.admits(entry.generation,proof)"),
            validate.index("entry.validate_predecessor("),
        )
        current = function_flow(table, "validateRetainedAt")
        for required in (
            "!self.publicServing()",
            "cut.configuration!=config.epoch-1",
            "!std.meta.eql(config.parent,seal)",
            "trycancellation.check()",
            "wait.run(.admission,Peer.validateRetainedPrefixAt,",
        ):
            self.assertIn(required, current)
        quorum = function_flow(
            (src / "quepaxa/peer.zig").read_text(), "validateRetainedPrefixAt"
        )
        for required in (
            "capture.log.prefixHash(index)",
            "trycapture.requireHash(parent.index,parent.hash)",
            "trycapture.requireHash(capture.expected.index,capture.expected.hash)",
            "self.readSnapshot(sink,random,max_entries,max_rounds,&capture)",
        ):
            self.assertIn(required, quorum)

    def test_statement_authority_denials_stop_owner_discovery_and_voter_retry(self):
        src = ROOT / "antfly/src"
        txn = (src / "api/distributed_txn.zig").read_text()
        self.assertIn(
            "permissionFailure(failure)", function_flow(txn, "deniedStatementAuthority")
        )
        terminal = function_flow(txn, "terminalStatementDeliveryFailure")
        self.assertIn("if(deniedStatementAuthority(failure))returntrue", terminal)
        metadata = (src / "metadata/service.zig").read_text()
        delivery = function_flow(metadata, "retryFailure")
        self.assertLess(
            delivery.index("if(statement_rpc.deniedStatementAuthority(err))returnerr"),
            delivery.index("terminalStatementDeliveryFailure(err)"),
        )
        for method in ("resumeRangeParents", "resumeStatementSplit", "discoverProof"):
            with self.subTest(method=method):
                self.assertIn(
                    "if(statement_rpc.terminalStatementDeliveryFailure(err))returnerr",
                    function_flow(metadata, method),
                )

        runtime = (src / "data/runtime.zig").read_text()
        self.assertIn(
            ".terminalStatementDeliveryFailure(failure)",
            function_flow(runtime, "terminalStatementAuthorityFailure"),
        )
        for owner, method in (
            ("RemoteInstallation", "load"),
            ("SplitAuthority", "load"),
            ("ParentRequest", "load"),
            ("DataServer", "barrierAuthority"),
            ("DataServer", "sourceStepAuthority"),
        ):
            with self.subTest(owner=owner, method=method):
                flow = function_flow(runtime.split(f"const {owner} = ", 1)[1], method)
                self.assertIn(
                    "if(terminalStatementAuthorityFailure(err))returnerr", flow
                )

    def test_successor_claim_rechecks_predecessor_slots_under_the_peer_lock(self):
        data = ROOT / "antfly/src/data"
        table = (data / "quepaxa_table.zig").read_text()
        claim = function_flow(table, "claimInstalledWork")
        self.assertLess(
            claim.index("successorClaimClose("),
            claim.index("self.requireMountedPrefixAfter("),
        )
        self.assertLess(
            claim.index("self.requireMountedPrefixAfter("),
            claim.index("self.chooseStatement("),
        )
        observe = function_flow(
            table.split("const WorkObservation = struct", 1)[1], "open"
        )
        self.assertLess(
            observe.index("immediatelyPrecedesHandoffs("),
            observe.index("if(capture.prefix_only)return"),
        )
        replay = function_flow(
            (data / "quepaxa_replica.zig").read_text(), "replayInherited"
        )
        self.assertLess(
            replay.index("!std.meta.eql(tryself.log.prefixHash(cut.index),cut.hash)"),
            replay.index(
                "binding.inherited=.{.ptr=self,.require=requireInheritedEntry}"
            ),
        )
        self.assertLess(
            replay.index(
                "defer{binding.inherited=null;binding.predecessor_history=null;}"
            ),
            replay.index("tryreplaySuccessor("),
        )
        check = function_flow(
            (data / "quepaxa_replica.zig").read_text(), "requireInheritedEntry"
        )
        self.assertIn("binding!=&self.application_binding", check)
        self.assertIn("self.log.executedCommand(index,bytes)", check)
        self.assertIn("original.epoch!=term", check)

    def test_storage_owns_physical_dependencies_and_fork_lifetimes(self):
        api = ROOT / "antfly/src/api"
        local = ROOT / "antfly-embedded/src"
        storage = local / "storage"
        # A statement can span replicas with different keyrings. Neither
        # authority claims nor callers get a storage-generation capability.
        for path in [
            storage / "statement_read_fence.zig",
            storage / "relational_read_view.zig",
            storage / "single_source_cypher.zig",
            api.parent / "storage/retained_read_registry.zig",
            *api.glob("retained_read_*.zig"),
            api / "table_reads.zig",
            api / "kernel_owner_source.zig",
            *(
                local / "capi" / name
                for name in ("sql.zig", "sql_graph.zig", "cypher.zig")
            ),
        ]:
            with self.subTest(path=path):
                source = path.read_text()
                self.assertNotRegex(
                    source,
                    r"\b(?:KeyGeneration|OwnerPins|key_pins?|key_generation|pinIndependent|pinPrimary|retainSnapshot|SnapshotRetention|snapshot_readers|encryption_generation)\b",
                )
                self.assertNotRegex(
                    source, r'@import\("(?:[^"]*/storage/)?snapshot_retention\.zig"\)'
                )
        backend = (storage / "lsm_backend.zig").read_text()
        drain = function_flow(backend, "generationReadersDrained")
        self.assertIn("self.snapshot_readers.load(.acquire)==0", drain)
        self.assertNotIn(
            "snapshot_readers", function_flow(backend, "activeVersionReaders")
        )
        # The existing erased transaction anchor also guards the DEK. A
        # descendant can fork again after the statement token has closed.
        erased = (storage / "backend_erased.zig").read_text()
        finalize = function_flow(erased, "finalizeAbort")
        self.assertLess(
            finalize.index("self.handle.abort()"),
            finalize.index("allocator.destroy(self)"),
        )
        self.assertLess(
            finalize.index("allocator.destroy(self)"),
            finalize.index("retention.deinit()"),
        )
        fork = function_flow(
            erased.split("fn readTxnFromWithParent(", 1)[1], "forkRead"
        )
        self.assertIn("parent.parent_releaseorelseparentReleaseFor(parent)", fork)
        self.assertIn("tryanchor.retain_snapshot(anchor.ptr)", fork)
        self.assertIn("readTxnFromWithParent(alloc,forked,anchor)", fork)
        read = function_flow(
            (storage / "docstore.zig").read_text(), "beginStatementRead"
        )
        self.assertIn("errdefertxn.abort()", read)
        self.assertIn("trytxn.read.?.bindSnapshot(.capture(db))", read)
        db = (storage / "db/db.zig").read_text()
        for name in (
            "captureRelationalStatementSnapshotLocal",
            "openDocumentReadSessionAtSnapshot",
            "openDocumentTextReadSession",
            "beginRelationalRowsAtSnapshot",
        ):
            self.assertIn(".beginStatementRead(self,", function_flow(db, name), name)
        for name in (
            "relationalGraphSnapshotPage",
            "openDocumentReadSessionAtSnapshot",
            "openRelationalReadSessionAtSnapshot",
            "beginRelationalRowsAtSnapshot",
        ):
            self.assertIn(
                "cut.requireOwner(self.core.store)", function_flow(db, name), name
            )
        pinned = function_flow(
            (storage / "db/cypher_pinned_read.zig").read_text(), "captureSelected"
        )
        self.assertIn(".beginStatementRead(db,", pinned)
        hydration = (storage / "db/query_read_lease.zig").read_text()
        for name in ("relationalRows", "documentRows"):
            self.assertIn(
                ".beginStatementRead(self.db,", function_flow(hydration, name)
            )
        ranked = db.split("pub const RankedStatement = struct", 1)[1]
        capture = function_flow(db, "captureRankedStatement")
        self.assertEqual(2, capture.count(".retention=.capture(self)"))
        # Namespace descriptors borrow catalog data. Release each child
        # (including unused reservations) before its parent lease, then
        # drop the statement's storage retention after all reader cleanup.
        sparse = db.split("const SparsePin = struct", 1)[1]
        reservations = function_flow(ranked, "discardReservations")
        self.assertIn("for(statement.reserved_vectors)|*pin|pin.deinit()", reservations)
        for owner, method, releases in (
            (sparse, "deinit", ("pin.txn.abort()", "pin.lease.release()")),
            (
                ranked,
                "releaseVector",
                (
                    "statement.discardReservations()",
                    "for(statement.vectors)|*pin|pin.deinit()",
                    "statement.reader.db.endPublishedDenseSearch()",
                ),
            ),
            (
                ranked,
                "deinit",
                (
                    "statement.releaseVector()",
                    "if(statement.sparse_pin)|*pin|pin.deinit()",
                    "statement.reader.release()",
                    "statement.arena.deinit()",
                    "statement.retention.deinit()",
                ),
            ),
        ):
            with self.subTest(method=method, releases=releases):
                cleanup = function_flow(owner, method)
                positions = [cleanup.index(step) for step in releases]
                self.assertEqual(positions, sorted(positions))
        lease = (
            (api / "kernel_owner_source.zig")
            .read_text()
            .split("const Lease = struct", 1)[1]
        )
        release = function_flow(lease, "deinit")
        self.assertLess(
            release.index("readers.refs.fetchSub("),
            release.index("self.source.release("),
        )
        bound = (
            (api / "table_reads.zig")
            .read_text()
            .split("const BoundTableReadSource = struct", 1)[1]
        )
        for name in ("openRelationalStatementSnapshot", "openRelationalStatement"):
            self.assertIn(
                "captureRelationalStatementSnapshotAtFence(", function_flow(bound, name)
            )
        close = function_flow(
            bound.split("const RetainedStatementRead = struct", 1)[1], "close"
        )
        self.assertLess(
            close.index("CursorCleanup.releaseViews("), close.index("cut.deinit()")
        )

    def test_standby_reader_and_collector_share_the_generation_lease(self):
        root = ROOT / "antfly/src"
        startup = function_flow(
            (root / "standalone/runtime.zig").read_text(), "runFromIterator"
        )
        self.assertLess(
            startup.index("constgeneration_pin="),
            startup.index("hotStandbySeedValidateActivatedGeneration("),
        )
        self.assertIn("deferif(generation_pin)|file|file.close(", startup)
        standby = root / "storage/hot_standby"
        lock = function_flow((standby / "activation_pin.zig").read_text(), "lock")
        for required in (
            "generation_receipt_name",
            ".lock=if(exclusive).exclusiveelse.shared",
            ".follow_symlinks=false",
        ):
            self.assertIn(required, lock)
        prune = function_flow(
            (standby / "local_generation_gc.zig").read_text(), "pruneWithOptions"
        ).split("for(candidates.items,0..)", 1)[1]
        held = prune.index("activation_pin.tryReclaim(io,source_path))orelsecontinue")
        for operation in ("deletePairedGenerationIfPresent(", ".rename("):
            self.assertLess(held, prune.index(operation))
        reads = (root / "api/table_reads.zig").read_text()
        reader = reads.split("const RetainedSingleOwnerRead = struct", 1)[1]
        for method in ("next", "countRows", "normalize"):
            issued = function_flow(reader, method)
            checks = issued.split("tryproof.validate()")
            self.assertEqual(3, len(checks))
            self.assertIn("self.view.", checks[1])

    def test_embedded_sql_and_graph_use_the_admitted_owner_snapshot(self):
        local = ROOT / "antfly-embedded/src"
        source = (local / "capi/sql.zig").read_text()
        sql = source.split("const Statement = struct", 1)[1]
        selection = function_flow(source, "selectRead")
        self.assertIn("source.db!=db", selection)
        self.assertIn("identity_namespace.table_id!=table.id", selection)
        opened = function_flow(sql, "openStatement")
        self.assertIn("self.selectRead(request.table,expected)", opened)
        self.assertLess(
            opened.index("fence.owner!="), opened.index("source.openSearch(")
        )
        self.assertIn(
            "if(slot.*==null)slot.*=trysource.db.captureRelationalStatementSnapshotAtFence(fence)",
            opened,
        )
        self.assertLess(
            opened.index("errdeferstatement.releaseSnapshots("),
            opened.index("errdeferfor(cursors"),
        )
        close = function_flow(sql, "close")
        self.assertLess(
            close.index("cursor.close("), close.index("self.releaseSnapshots(")
        )
        for kind in ("Document", "Relational"):
            self.assertIn(
                f"self.db.open{kind}ReadSessionAtSnapshot(",
                function_flow(sql, "openNative"),
            )
        graph = (
            (local / "capi/cypher.zig")
            .read_text()
            .split("pub const Read = struct", 1)[1]
        )
        pin = function_flow(graph, "pin")
        for check in ("fence.owner!=", "self.owners,owner)==null"):
            self.assertLess(pin.index(check), pin.index("captureCypherPinnedSnapshot("))
        release = function_flow(graph, "unpin")
        self.assertLess(
            release.index("entry.cut.deinit()"), release.index("arena.deinit(")
        )
        direct = function_flow(
            (local / "storage/single_source_cypher.zig").read_text(), "queryJson"
        )
        self.assertLess(
            direct.index("captureCypherPinnedSnapshot("),
            direct.index("deferstatement.pinned.cut.deinit()"),
        )

    def test_native_timeline_remount_needs_verified_cut_and_private_generation(self):
        server = ROOT / "antfly/src"
        local = ROOT / "antfly-embedded/src/storage"
        install = function_flow(
            (server / "capi/server_owner.zig").read_text(),
            "prepareNativeStorageSnapshotWithContext",
        )
        self.assertLess(
            install.index("trystatement_route.decode("),
            install.index("snapshot_receiver.prepareStream("),
        )
        self.assertLess(
            install.index("trystatement_route.verifyPrimary("),
            install.index("transfer.installStaged("),
        )
        receive = function_flow(
            (server / "raft/storage/native_snapshot_receiver.zig").read_text(),
            "prepareStream",
        )
        repair = receive.index("trydb.DB.repairVerifiedPrimarySnapshotWithKeys(")
        for check in (
            "tryverify(&candidate,expected,receipt)",
            "expected.originorelsereturnerror.InvalidTimelineOwner",
            "std.meta.eql(cut.position,origin.applied",
            "std.meta.eql(cut.position,applied",
            ".cancellation=cancellation",
        ):
            self.assertLess(receive.index(check), repair)
        restore = function_flow(
            (local / "db/db.zig").read_text(), "finishSnapshotRuntimeRepair"
        )
        self.assertLess(
            restore.index("opts.staged_generationorelsereturn"),
            restore.index("trytransactions_mod.remountNativeTimeline("),
        )
        transactions = (local / "transactions.zig").read_text()
        move = function_flow(transactions, "remountNativeTimeline")
        for check in (
            "trystaged.validatePath(path)",
            "staged.sealedorstaged.published",
            "trymount.cancellation.check()",
        ):
            self.assertLess(move.index(check), move.index("trymount.stageHead("))
        pages = function_flow(transactions, "remountNativeRetirements")
        self.assertLess(
            pages.index("tryRetirement.decode("), pages.index("trystore.putBatch(")
        )
        self.assertIn("trystore.scanPrefixPageBytes(", pages)
        self.assertGreaterEqual(pages.count("trymount.cancellation.check()"), 2)

    def test_cold_replica_reads_share_key_checks_and_disable_creation(self):
        server = ROOT / "antfly/src"
        protection = (server / "storage/replica_protection.zig").read_text()
        options = function_flow(protection, "coldOptions")
        self.assertIn(".create_if_missing=false", options)
        self.assertIn(".start_independent_maintenance=false", options)
        present = function_flow(protection, "coldDirectoryPresent")
        for check in (
            "enrollmentPresent(io,group,name)",
            "stat.kind!=.directory",
            'regularFile(io,dir,"directory.key")',
            "managedand!has_key",
            "has_keyand!managed",
        ):
            self.assertIn(check, present)
        self.assertIn(
            "coldDirectoryPresent(io,path,managed)",
            function_flow(protection, "coldRestoreDirectoryPresent"),
        )
        linked = (server / "capi/server_owner.zig").read_text()
        cold = function_flow(linked, "storageOwnerHiddenRestoreJson")
        admission = cold[: cold.index("db_mod.DB.open(")]
        self.assertIn("TablePath.coldOptions(", admission)
        self.assertIn("TablePath.coldDirectoryPresent(", admission)
        self.assertIn("TablePath.coldRestoreDirectoryPresent(", admission)
        physical = (server / "api/table_writes.zig").read_text()
        for name in (
            "readHotStandbyHiddenOwnerBootstrap",
            "captureHotStandbySeedHiddenReplicaSnapshot",
        ):
            owner = function_flow(physical, name)
            self.assertIn(
                "TablePath.coldRestoreDirectoryPresent(",
                owner[: owner.index("db_mod.DB.open(")],
            )
            self.assertIn("db_mod.DB.open(alloc,path,TablePath.coldOptions(", owner)

    def test_restore_and_capture_borrow_one_directory_provider_per_open(self):
        server = ROOT / "antfly/src"
        restore = (server / "storage/restore_owner.zig").read_text()
        capture = (server / "capi/server_owner.zig").read_text()
        for source, owner in (
            (restore, "restoreSpoolKey"),
            (capture, "storageOwnerSnapshotCapture"),
        ):
            self.assertIn(
                ".storageMount().directoryKeyForRead()",
                function_flow(source, owner),
            )
        self.assertEqual(
            list(operations(restore, {"directoryKeyForRead"})),
            [("restoreSpoolKey", "directoryKeyForRead")],
        )
        resident = function_flow(restore, "executeResident")
        self.assertEqual(resident.count("restoreSpoolKey("), 1)
        self.assertIn("ensureSource(alloc,env,target,input,protection,", resident)
        self.assertIn(
            "openSourceDecoder(target.alloc,env,target,input,protection,", resident
        )
        source = function_flow(restore, "ensureSource")
        self.assertNotIn("restoreSpoolKey(", source)
        self.assertEqual(source.count("requireDecoderEnrollment(env.io,protection,"), 2)
        self.assertEqual(
            source.count("openSourceDecoder(alloc,env,target,input,protection,"), 2
        )
        decoder = function_flow(restore, "openSourceDecoder")
        self.assertNotIn("restoreSpoolKey(", decoder)
        self.assertNotIn("lsmBackend()", decoder)
        self.assertIn(
            "protectionorelsereturnerror.NativeBackupRestoreKeyringUnavailable;",
            decoder,
        )

    def test_binding_guard_distinguishes_fixtures_and_production(self):
        source = """
            test "fixture" { _ = try IndexManager.init(a, dir); }
            fn open() void {
                _ = try IndexManager.initWithOptions(a, dir, .{});
                const storage_binding = try foreign.openIndex(kind, cfg.name);
                _ = .{ .directory_index = null };
                opts.directory_index = storage_binding.directory orelse fallback;
                @field(opts, "directory_index") = null;
            }
        """
        self.assertEqual(
            list(
                operations(source, {"init", "initWithOptions"}, receiver="IndexManager")
            ),
            [("open", "initWithOptions")],
        )
        self.assertEqual(
            list(operations(source, {"directory_index"}, check_binding=True)),
            [
                (
                    "open",
                    "storage_binding = try foreign . openIndex ( kind , cfg . name )",
                ),
                ("open", "directory_index = null"),
                (
                    "open",
                    "directory_index = storage_binding . directory orelse fallback",
                ),
                ("open", "@field:directory_index"),
            ],
        )

    def test_rebinding_indexes_preserves_scratch_without_borrowing_foreign_keys(self):
        storage = ROOT / "antfly-embedded/src/storage"
        config = (storage / "db/config.zig").read_text()
        self.assertIn(
            "resolved.protection=overrides.protection.scratchRequirement();",
            "".join(t.value for t in tokens(config)),
        )
        mount = (storage / "db/protection.zig").read_text()
        self.assertIn(
            "returnManager.initMounted(alloc,path,input,self);",
            function_flow(mount, "openIndexes"),
        )
        manager = (storage / "db/catalog/index_manager.zig").read_text()
        self.assertIn(
            "returninitBound(alloc,base_path,opts,mount.indexes());",
            function_flow(manager, "initMounted"),
        )
        bound = function_flow(manager, "initBound")
        self.assertLess(
            bound.index("constprotection=opts.resolveProtection(inherited);"),
            bound.index("tryalloc.create("),
        )
        self.assertIn(".protection=protection,", bound)
        self.assertNotIn("opts.protection", bound)
        self.assertIn(
            "if(!builtin.is_test)@compileError(",
            function_flow(manager, "initWithOptions"),
        )
        sink = (storage / "lite/native_catalog_sink.zig").read_text()
        self.assertEqual(
            list(operations(sink, {"page_cipher", "requiresArtifactProtection"})),
            [("sink", "requiresArtifactProtection")],
        )

    def test_directory_index_keys_require_enrollment(self):
        # The journal has one fixed name on every primary. All other
        # durable named children must be admitted before deriving a key,
        # including direct opens outside the catalog and retained readers.
        storage = ROOT / "antfly-embedded/src/storage"
        wal = (storage / "lsm_backend/wal_cipher.zig").read_text()
        self.assertIn(
            "if(name.len==0)returnerror.InvalidArgument;tryself.requireIndexMetadata();",
            function_flow(wal, "requireNamedIndex"),
        )
        for file, function, admission, use in (
            (
                "lsm_backend/wal_cipher",
                "deriveEnrolled",
                "if(self==.change_journal){if(!std.mem.eql(u8,index_name,journal_name))"
                "returnerror.InvalidArgument;}elsetryparent.requireNamedIndex(index_name);",
                ".deriveIndex(",
            ),
            (
                "lsm_backend/wal_cipher",
                "hbcCompatibility",
                "tryparent.requireIndexMetadata();",
                ".deriveIndex(",
            ),
            (
                "protected_posting_segment",
                "init",
                "tryparent.requireNamedIndex(name);",
                ".hash(name,",
            ),
            (
                "leann_store",
                "directoryGraphProtection",
                "tryowner.requireNamedIndex(name);",
                ".controlTag(",
            ),
            (
                "db/derived/index_generation_manifest",
                "derive",
                "tryparent.requireNamedIndex(name);",
                ".deriveIndex(",
            ),
        ):
            with self.subTest(function=function):
                body = function_flow((storage / f"{file}.zig").read_text(), function)
                self.assertLess(body.index(admission), body.index(use))

    def test_raw_directory_key_derivations_require_review(self):
        # Check references including aliases, not domain strings. Otherwise a
        # new adapter could choose a fresh label outside the shared policy.
        methods = {"deriveIndex", "controlTag", "hbcCompatibility"}
        example = """
            test "format fixture" { _ = owner.deriveIndex(name, domain); }
            fn open() void {
                const raw = Owner.deriveIndex;
                _ = @field(owner, "controlTag");
                _ = owner.@"hbcCompatibility";
            }
        """
        self.assertEqual(
            list(operations(example, methods, bare=methods)),
            [
                ("open", "deriveIndex"),
                ("open", "@field:controlTag"),
                ("open", "hbcCompatibility"),
            ],
        )
        reviewed = {
            "deriveIndex": {
                "../common/backup_files": ["verifyDirectoryIndexArtifact"],
                "db/backfill_state": ["decode", "publishEncodedWithIo"],
                "db/catalog/index_manager": [
                    "encodeIndexRootPointer",
                    "readIndexRootPointer",
                ],
                "db/db": ["cursorScope"],
                "db/derived/index_generation_manifest": ["derive"],
                "db/derived/index_repair_state": [
                    "decodeCheckpoint",
                    "writeUnlockedAt",
                ],
                "lsm_backend/wal_cipher": ["deriveEnrolled"] * 6
                + ["hbcCompatibility", "deriveSourceVectors"],
                "protected_posting_segment": ["walOwner"],
                "protected_vector_block": ["shardScope"],
                "protected_vector_wal": [
                    "postingControlScope",
                    "vectorManifestScope",
                    "vectorScope",
                ],
                "retained_spool_view": ["open"],
                "rewrite_tail_spool": ["receiveScoped"],
                "source_vector_control": ["controlScope"],
            },
            "controlTag": {
                "db/source_artifact_file": ["initInternal"] * 2,
                "leann_store": ["directoryGraphProtection"],
                "lsm_backend": ["admitWalProtection"],
                "lsm_backend/wal": [
                    "decodeCheckpoint",
                    "writeBoundCheckpointIndex",
                    "verifyReplayTag",
                    "writeBoundReplayIndex",
                ],
                "lsm_backend/wal_checkpoint": ["checkpointKey"] * 3
                + ["seal", "verifyIfPresent"],
                "lsm_backend/wal_cipher": ["directoryMarker"] * 3
                + ["indexTag"] * 2
                + ["deriveIndex", "manifestKey", "unloggedMarker"],
                "posting_segment_store": ["authorityForOwner"],
                "protected_posting_segment": ["derive"],
                "protected_text_segment": ["directorySegmentProtection"],
                "rewrite_tail_spool": ["receiveScoped"],
                "vector_block_store": ["readerOwner"],
            },
            "hbcCompatibility": {
                "hbc_adapter": ["openWithLsmOptions"],
                "lsm_backend/wal_cipher": ["deriveEnrolled"],
            },
        }
        storage = ROOT / "antfly-embedded/src/storage"
        expected = [
            ((storage / f"{file}.zig").resolve(), function, method)
            for method, files in reviewed.items()
            for file, functions in files.items()
            for function in functions
        ]
        expected.append(
            (
                ROOT / "antfly/src/metadata/managed_checkpoint_journal.zig",
                "openBinding",
                "controlTag",
            )
        )
        actual = []
        for root in (ROOT, ROOT.parent / "lib"):
            for path in root.rglob("*.zig"):
                if ".zig-cache" in path.parts or SKIP_DIRS.intersection(path.parts):
                    continue
                source = path.read_text()
                if not any(name in source for name in methods):
                    continue
                actual.extend(
                    (path, function, method)
                    for function, method in operations(source, methods, bare=methods)
                    if method != "protect_pages"
                )
        self.assertCountEqual(actual, expected)

    def test_membership_journal_inherits_the_directory_and_pins_each_command(self):
        source = (
            ROOT / "antfly/src/metadata/managed_checkpoint_journal.zig"
        ).read_text()
        opened = function_flow(source, "openBinding")
        for guard in (
            "if(!context.setting_admin)",
            "managed.required_wal_cipher=.aes256_gcm",
            ".directory_key=managed",
            ".durability=.full",
            ".wal_sync_on_commit=true",
            "!backend.commitProvidesDurability()",
            "!scope.managed",
            "scope.runs==null",
            "scope.required_write_suite!=.aes256_gcm",
            "scope.write_suite!=.aes256_gcm",
        ):
            self.assertLess(opened.index(guard), opened.index("scope.controlTag("))
        self.assertIn(
            'scope.controlTag("antfly/managed-checkpoint-plan/cursor-key/v1", &self.binding.ref.operation)',
            source,
        )
        self.assertIn("secureZero(u8,&self.auth_key)", function_flow(source, "release"))
        update = function_flow(source, "replace")
        self.assertIn("tryrequireCommand(payload,digest)", update)
        self.assertIn("!std.mem.eql(u8,payload,previous)", update)
        self.assertLess(update.index("txn.put("), update.index("self.commit(&txn,"))
        self.assertLess(update.index("txn.delete("), update.index("self.commit(&txn,"))
        commit = function_flow(source, "commit")
        self.assertLess(commit.index("txn.put("), commit.index("txn.commit()"))
        self.assertIn("self.uncertain=true", commit)

    def test_checkpoint_journal_reports_the_mounted_envelope_before_mutation(self):
        command = (ROOT / "antfly/src/cmd/managed_checkpoint.zig").read_text()
        run = function_flow(command, "drive")
        report = run.index(
            "report.journal=trystore.handle.backend.directoryKeyInventory(a)"
        )
        self.assertLess(run.index("deferstore.close()"), report)
        self.assertLess(report, run.index("advance("))
        embedded = ROOT / "antfly-embedded/src"
        inventory = function_flow(
            (embedded / "storage/lsm_backend.zig").read_text(), "directoryKeyInventory"
        )
        locked = inventory.index("runtime_mod.lockBackend(")
        captured = inventory.index("directory_key.Inventory.capture(")
        for field in (
            "self.directory_key_envelope",
            "self.owned_directory_protection",
            "self.directory_key_dependency",
        ):
            self.assertLess(locked, inventory.index(field))
            self.assertLess(inventory.index(field), captured)
        for extra_io in ("readFile", "unwrap(", "provider.", "openFile"):
            self.assertNotIn(extra_io, inventory)
        receipt = (embedded / "common/directory_key.zig").read_text()
        self.assertIn(
            "Inventory.capture(", function_flow(receipt, "verifyRetainedEnvelopeJson")
        )
        self.assertIn(
            "dependency.writeReport(stream,.directory,",
            function_flow(
                receipt[receipt.index("pub fn deinit(self: *Inventory") :],
                "jsonStringify",
            ),
        )

    def test_checkpoint_pins_share_the_run_retention_authority(self):
        embedded = ROOT / "antfly-embedded/src"
        backend = (embedded / "storage/lsm_backend.zig").read_text()
        pin = function_flow(backend, "pinNativeCheckpoint")
        self.assertIn("run_snapshot_refs.retainEnvelope(", pin)
        self.assertIn("self.directory_key_dependencyorelsereturnerror.", pin)
        self.assertIn(".retained_envelope=retained", pin)
        checkpoint = backend[backend.index("pub const NativeCheckpoint = struct") :]
        release = function_flow(checkpoint, "deinit")
        self.assertIn("run_snapshot_refs.release(path)", release)
        self.assertIn("run_snapshot_refs.releaseEnvelope(pin)", release)
        retain = function_flow(backend, "retainEnvelope")
        self.assertIn("pin.dependency.eql(mounted)", retain)
        self.assertIn("pin.pins=trystd.math.add(", retain)
        report = function_flow(backend, "directoryKeyInventory")
        self.assertIn("pinned_checkpoints=tryrun_snapshot_refs.inventory(", report)
        receipt = (embedded / "common/directory_key.zig").read_text()
        self.assertIn(
            "self.registration.value.writeReport(stream,.directory,",
            function_flow(
                receipt[receipt.index("pub const Retained = struct") :], "jsonStringify"
            ),
        )

    def test_lite_generations_own_authenticated_receipts_on_all_open_paths(self):
        embedded = ROOT / "antfly-embedded/src"
        native = (embedded / "storage/lite/native.zig").read_text()
        opened = function_flow(native, "openWithRuntime")
        self.assertLess(
            opened.index("ProtectedHeader.decodeWithKey("),
            opened.index("ProtectedHeader.registerAuthenticated("),
        )
        self.assertIn("opened.dependency.register(allocator)", opened)
        created = function_flow(native, "createWithRuntime")
        self.assertIn("ProtectedHeader.registerAuthenticated(", created)
        compacted = function_flow(native, "prepareCompactImage")
        self.assertIn("trynext.takeRegistration()", compacted)
        take = function_flow(native, "takeRegistration")
        self.assertLess(
            take.index(
                "registration.value.eql(tryFileKeyDependency.fromAuthenticated("
            ),
            take.index("self.registration=null"),
        )
        export = function_flow(native, "exportSnapshot")
        self.assertLess(
            export.index("GenerationKey.wrap("),
            export.index("destination.verifySnapshotDependency("),
        )
        self.assertLess(
            export.index("destination.verifySnapshotDependency("),
            export.index("publishSnapshotFile("),
        )
        replacement = function_flow(native, "replacementGenerationKey")
        self.assertIn("GenerationKey.copyAuthenticated(", replacement)
        self.assertIn("opened.dependency,", replacement)
        self.assertIn("tryself.keyDependency()", compacted)
        for generation in (opened, created, compacted):
            self.assertIn(".key_registration=registration", generation)
        publish = function_flow(native, "replaceWithPreparedGenerationAt")
        self.assertIn("&self.key_registration,&prepared.key_registration", publish)
        capture = function_flow(native, "captureGenerationKey")
        self.assertIn("receipt.eql(tryFileKeyDependency.fromAuthenticated(", capture)
        self.assertNotIn("provider.", capture)

        documents = (embedded / "storage/lite/protected_documents.zig").read_text()
        self.assertIn(
            "native.GenerationKey.wrap(", function_flow(documents, "createWithSchema")
        )
        mount = function_flow(documents, "mount")
        self.assertLess(
            mount.index("dependency.identity.eql(s.keyIdentity())"),
            mount.index("s.field_dependency=dependency"),
        )
        self.assertIn(
            "verified.eql(self.field_dependencyorelsereturnerror.",
            function_flow(documents, "secret"),
        )
        self.assertIn(
            "self.field_dependency=dependency",
            function_flow(documents, "installFieldEnvelope"),
        )
        self.assertIn(
            "verified.eql(registered)",
            function_flow(documents, "authenticatedGeneration"),
        )

    def test_disposable_range_keys_retain_their_own_receipts(self):
        lake = (
            ROOT / "antfly-embedded/src/serverless/query/lake_parquet_rowgroup.zig"
        ).read_text()
        keys = lake[lake.index("const RangeKeys = struct") :]
        self.assertIn(
            "out.dependency=trycache_key_mount.mount(",
            function_flow(keys, "mount"),
        )
        self.assertIn(
            ".value.describe(.cache_envelope)",
            function_flow(lake, "keyDependency"),
        )

    def test_generation_manifest_overrides_follow_aliases_and_complete_context(self):
        source = """
            const m = catalog.storage_db_derived_index_generation_manifest;
            const receipt = namespace;
            const namespace: type = @import("derived/index_generation_manifest.zig");
            test "plaintext" { try receipt.load(a, path); }
            test { try m.load(a, path); }
            fn repair() !void {
                // try receipt.load(a, path);
                try m.loadWithStorage(self.generationContext(), a, path);
                try @field(receipt, "loadWithStorage")(.{ .files = f, .parent = null }, a, path);
                try receipt.loadWithStorage(self.generationContext() orelse .{}, a, path);
                const read = receipt.load;
                try @import("index_generation_manifest.zig").load(a, path);
                try unrelated.load(a, path);
            }
        """
        self.assertEqual(
            list(
                generation_manifest_overrides(
                    source,
                    {"load", "loadWithStorage"},
                    {"repair": "self.generationContext()"},
                )
            ),
            [
                ("repair", "loadWithStorage", ".{.files=f,.parent=null}"),
                ("repair", "loadWithStorage", "self.generationContext()orelse.{}"),
                ("repair", "load", None),
                ("repair", "load", "a"),
            ],
        )

    def test_generation_manifest_callers_inherit_the_mounted_owner(self):
        embedded = ROOT / "antfly-embedded/src"
        db = embedded / "storage/db"
        manifest = (db / "derived/index_generation_manifest.zig").read_text()
        declarations = tokens(manifest)
        methods = {
            declarations[i + 2].value
            for i, token in enumerate(declarations)
            if token.value == "pub" and declarations[i + 1].value == "fn"
        }
        manager = db / "catalog/index_manager.zig"
        owners = {
            db / "db.zig": {
                "*": "self.core.index_manager.generationContext()",
                "testDagFieldActivation": "manager.generationContext()",
            },
            manager: {
                "*": "self.generationContext()",
                "publishRestoredNativePhysicalGeneration": "manager.generationContext()",
                "checkRestoredNativeGeneration": "manager.generationContext()",
            },
        }
        exceptions = [
            (path, *operation)
            for path in embedded.rglob("*.zig")
            for operation in generation_manifest_overrides(
                path.read_text(), methods, owners.get(path, {})
            )
        ]
        # A staged restore binds the future shadow path. A retained-file
        # audit already owns the pinned artifact. The only unbound read is
        # the negative test in a helper declared outside its Zig test block.
        self.assertCountEqual(
            exceptions,
            [
                (
                    manager,
                    "publishRestoredNativePhysicalGeneration",
                    "writeReadyForPhysicalFormatWithStorage",
                    "context",
                ),
                (
                    embedded / "common/backup_files.zig",
                    "verifyDirectoryIndexArtifact",
                    "decodeWithContext",
                    ".{.parent=&artifact.protection}",
                ),
                (manager, "checkRestoredNativeGeneration", "load", "alloc"),
            ],
        )
        self.assertIn(
            "std.testing.expectError(error.InvalidIndexGenerationManifest,index_generation_manifest.load(alloc,active_path))",
            function_flow(manager.read_text(), "checkRestoredNativeGeneration"),
        )

    def test_generation_manifest_staging_uses_the_same_scope_as_readers(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        policy = (db / "protection.zig").read_text()
        self.assertIn(
            ".directory=>|parent|parent,", function_flow(policy, "directoryParent")
        )
        self.assertIn(
            "return.{.files=files,.parent=self.directoryParent()};",
            function_flow(policy, "bindGeneration"),
        )
        manager = (db / "catalog/index_manager.zig").read_text()
        self.assertIn(
            "returnself.protection.bindGeneration(self.generation_storage);",
            function_flow(manager, "generationContext"),
        )
        manifest = (db / "derived/index_generation_manifest.zig").read_text()
        derive = function_flow(manifest, "derive")
        for check in (
            "constparent=self.parentorelsereturnnull;",
            "consttarget=self.publication_pathorelsepath;",
            "!std.mem.eql(u8,name,std.fs.path.basename(target))",
            "hash.update(std.fs.path.basename(shadow));",
            "hash.update(std.fs.path.basename(target));",
            "returnparent.deriveIndex(&hash.finalResult(),",
        ):
            self.assertIn(check, derive)
        write = function_flow(manifest, "writeReadyForPhysicalFormatWithStorage")
        seal = write.index(
            "constraw=if(scope)|*key|tryframe.seal(alloc,key,plain)elseplain;"
        )
        self.assertLess(write.index("varscope=trycontext.derive(index_path);"), seal)
        for sink in (
            "files.writeFileAbsolute(staging,raw)",
            "writer.interface.writeAll(raw)",
        ):
            self.assertLess(seal, write.index(sink))
        for operation, callee in (
            ("certifyReadyWithStorage", "validateReadyWithStorage"),
            ("validateReadyWithStorage", "loadReadyWithStorage"),
            ("loadReadyWithStorage", "loadNamedWithStorage"),
            ("loadNamedWithStorage", "loadWithStorage"),
            ("loadWithStorage", "decodeWithContext"),
        ):
            self.assertRegex(
                function_flow(manifest, operation),
                callee + r"\(context,alloc,index_path[,)]",
            )
        selected = function_flow(manager, "activeIndexSelectionForConfig")
        self.assertLess(
            selected.index("index_generation_manifest.loadNamedWithStorage("),
            selected.index("manifest.identity(pointer.relative)"),
        )
        self.assertIn(
            "if(manifest.config_hash!=types.indexConfigHash(cfg)){"
            "if(ready==null)returnerror.IndexGenerationManifestMismatch;"
            "tryself.verifyPromotedGraph(cfg,ready,pointer.relative);",
            selected,
        )
        promotion = function_flow(manager, "verifyPromotedGraph")
        for check in (
            "PromotedGraph.read(&txn,cfg.name)",
            "apply_state.loadProgressTxn(&txn,cfg.name)",
            "if(progress.config_hash!=types.indexConfigHash(cfg))returnmismatch;",
            "PromotedGraph.seal(self.artifact_projection_root,cfg,progress.generation,ready.?,relative)",
            "if(!std.mem.eql(u8,&expected,&value))returnmismatch;",
        ):
            self.assertIn(check, promotion)
        decode = function_flow(manifest, "decodeWithContext")
        self.assertIn("varscope=trycontext.derive(index_path);if(scope)|*key|{", decode)
        self.assertLess(
            decode.index("constplain=frame.open(alloc,key,raw)"),
            decode.index("trydecode(alloc,plain)"),
        )

    def test_generation_manifest_inventory_rechecks_the_pinned_file(self):
        source = ROOT / "antfly-embedded/src/common/backup_files.zig"
        audit = function_flow(source.read_text(), "verifyDirectoryIndexArtifact")
        # A retained generation can be replaced between opening and reporting.
        # Authenticate the bytes we measured, then recheck the pinned identity.
        audit = audit.split("request.kind==.index_generation){", 1)[1]
        read = audit.index("artifact.file.readPositionalAll(io,wire,0)")
        decode = audit.index(
            "trygeneration.decodeWithContext(.{.parent=&artifact.protection},alloc,index,wire)"
        )
        recheck = audit.index("tryartifact.recheck(io,request)")
        self.assertLess(read, decode)
        self.assertLess(
            audit.index("!pointer.validRelativeRepairIndexRoot(name,relative)"), decode
        )
        self.assertLess(decode, recheck)
        self.assertLess(recheck, audit.index("returnartifact.dependency.reportJson("))

    def test_generation_manifest_is_reauthenticated_even_on_restore_retry(self):
        manager = ROOT / "antfly-embedded/src/storage/db/catalog/index_manager.zig"
        restore = function_flow(
            manager.read_text(), "publishRestoredNativePhysicalGeneration"
        )
        # After a crash, the target can already exist. The authenticated
        # reread must be outside the branch that creates and renames it.
        branch = restore.index("if(!target_exists){") + len("if(!target_exists)")
        ts = tokens(restore[branch:])
        end = branch + ts[delimiter_pairs(ts)[0]].offset
        self.assertLess(
            restore.index("tryinitBound(alloc,db_root,.{},protection);"),
            restore.index("manager.readIndexRootPointer("),
        )
        stage = restore[branch:end]
        self.assertLess(
            stage.index(
                "varcontext=manager.generationContext();context.publication_path=shadow_index_path;"
                "tryindex_generation_manifest.writeReadyForPhysicalFormatWithStorage(context,alloc,canonical_path,",
            ),
            stage.index(
                "std.Io.Dir.rename(std.Io.Dir.cwd(),canonical_path,std.Io.Dir.cwd(),shadow_index_path,io)"
            ),
        )
        reopen = restore.index(
            "index_generation_manifest.loadReadyWithStorage(manager.generationContext(),alloc,shadow_index_path,generation_id,"
        )
        validate = restore.index(
            "if(manifest.ready_applied_sequence!=covered_source_sequenceormanifest.physical_format!=.dense_native_v2)returnerror.IndexGenerationManifestMismatch;"
        )
        self.assertLess(end, reopen)
        self.assertLess(reopen, validate)
        self.assertLess(
            validate, restore.index("manager.writeCertifiedIndexRootPointer(")
        )

    def test_mounted_indexes_inherit_child_storage(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        # Only the mounted owner can open production managers. Options
        # received from a split parent can contain a foreign key.
        for name in ("core.zig", "db.zig"):
            source = (db / name).read_text()
            self.assertIn(".storageMount().openIndexes(", source)
            if name == "db.zig":
                self.assertIn(
                    "opened_dest_store.owner.storageMount().openIndexes(", source
                )
            self.assertEqual(
                list(
                    operations(
                        source, {"initWithOptions", "init"}, receiver="IndexManager"
                    )
                ),
                [],
            )
        manager = (db / "catalog/index_manager.zig").read_text()
        self.assertIn("try self.protection.openIndex(kind, cfg.name)", manager)
        policy = (db / "protection.zig").read_text()
        self.assertIn("try self.requireIndex(kind)", policy)
        self.assertIn(
            "try self.core.index_manager.protection.requireIndex(cfg.kind)",
            (db / "db.zig").read_text(),
        )
        self.assertIn("self.protection.bindRebuild(", manager)
        # Check new catalog modules and repair paths too.
        methods = {
            "directory_text",
            "directory_index",
            "directory_parent",
            "rebuild_state",
            "posting_scope",
            "scratch_requires_encryption",
        }
        actual = {}
        catalog = db / "catalog"
        for path in catalog.rglob("*.zig"):
            source = path.read_text()
            self.assertNotIn(".protection.owner(", source)
            for function, method in operations(source, methods, check_binding=True):
                key = (path.relative_to(catalog).as_posix(), function)
                actual.setdefault(key, []).append(method)
        # Review each source and sink. Dense and sparse indexes share the
        # directory_index option but derive distinct scopes.
        expected = {
            "openDetachedKind": [
                "storage_binding = try self.protection.openIndex(kind, cfg.name)",
                "directory_text = storage_binding.directory",
                "scratch_requires_encryption = storage_binding.protected_scratch",
                "posting_scope = storage_binding.posting",
                "directory_index = storage_binding.leann",
                "directory_index = storage_binding.directory",
                "directory_parent = storage_binding.parent",
                "rebuild_state = self.rebuildState(.graph, path, cfg)",
            ],
            "resetSparseIndexForArtifactRebuild": [
                "storage_binding = try self.protection.openIndex(.sparse_vector, index_name)",
                "directory_index = storage_binding.directory",
            ],
            "reopenDenseIndexStorage": [
                "storage_binding = try self.protection.openIndex(.dense_vector, entry.config.name)",
                "posting_scope = storage_binding.posting",
            ],
        }
        self.assertEqual(
            actual,
            {
                ("index_manager.zig", function): [
                    " ".join(token.value for token in tokens(binding))
                    for binding in bindings
                ]
                for function, bindings in expected.items()
            },
        )

    def test_lite_and_archive_keys_use_fixed_size_envelopes(self):
        storage = ROOT / "antfly-embedded/src/storage"
        paths = [storage / "encrypted_backup.zig", *(storage / "lite").rglob("*.zig")]
        actual = Counter(
            (path.relative_to(storage).as_posix(), method)
            for path in paths
            for method in record_operations(path.read_text())
        )
        # The secret store handles arbitrary user values. Only that path
        # should need the variable-length record API in these modules.
        self.assertEqual(
            actual,
            Counter(
                {
                    ("encrypted_backup.zig", "KeyEnvelope"): 1,
                    ("lite/file_cipher.zig", "KeyEnvelope"): 1,
                    ("lite/protected_documents.zig", "KeyEnvelope"): 1,
                    ("lite/secret_store.zig", "open"): 1,
                    ("lite/secret_store.zig", "seal"): 1,
                }
            ),
        )

    def test_storage_keys_share_fixed_envelope_limits(self):
        for owner in (
            "antfly-embedded/src/common/directory_key.zig",
            "antfly-embedded/src/common/lake_cache_key.zig",
            "antfly-embedded/src/storage/encrypted_backup.zig",
            "antfly-embedded/src/storage/raft_snapshot_cipher.zig",
            "antfly/src/api/restore_spool.zig",
            "antfly/src/serverless/artifacts/protected_file.zig",
        ):
            with self.subTest(owner=owner):
                source = (ROOT / owner).read_text()
                self.assertEqual(list(record_operations(source)), ["KeyEnvelope"])
                self.assertIn(".maxEncodedBytes(", source)
                self.assertNotIn("max_wrapped_key_bytes", source)
                self.assertNotIn("record.max_record_bytes", source)

    def test_native_plaintext_restore_inherits_protected_primary_storage(self):
        server = ROOT / "antfly/src"
        transfer = function_flow(
            (server / "api/restore_materialization.zig").read_text(), "stepWithBudget"
        )
        policy = transfer.index(
            "protect_primary=protection!=nullandvector_spool.plaintextPrimary("
        )
        protected = transfer.index("if(protect_primaryor(protect_vectorsand", policy)
        download = transfer.index("vector_spool.stepPart(", protected)
        direct = transfer.index("plan.add(", download)
        self.assertIn("continue;", transfer[download:direct])
        self.assertNotIn("plan.add(", transfer[:protected])
        decoder = function_flow(
            (server / "storage/restore_owner.zig").read_text(), "openSourceDecoder"
        )
        self.assertIn("protection!=nullandvector_spool.plaintextPrimary(", decoder)
        self.assertIn("if(physical)opts.storage=view.storage()", decoder)
        self.assertNotIn(".external_backend", decoder)
        tree = (server / "api/restore_vector_spool.zig").read_text()
        self.assertIn("directory.open(", function_flow(tree, "primaryCipher"))
        self.assertIn("spool.Spool.openTreeFile(", function_flow(tree, "readPart"))

    def test_restore_spools_share_the_authenticated_envelope_and_descriptor(self):
        path = ROOT / "antfly/src/api/restore_spool.zig"
        production = path.read_text().split('\ntest "', 1)[0]
        self.assertEqual(list(record_operations(production)), ["KeyEnvelope"])
        self.assertIn(
            "binding.unlock(bytes,secret)", function_flow(production, "unlock")
        )
        audit = function_flow(production, "verifyEnvelope")
        self.assertIn("tryunlock(envelope(", audit)
        self.assertIn("dependency.reportJson(alloc,.restore_spool,", audit)
        self.assertNotIn("openCipher(", audit)
        live = function_flow(production, "openCipher")
        self.assertIn("tryunlock(binding,bytes,&secret)", live)
        self.assertIn("trydependency.register(alloc)", live)
        self.assertIn("binding.wrapTracked(", live)
        self.assertLess(
            live.index("trywrapped.dependency.register(alloc)"),
            live.index("native.writeFileDurable("),
        )
        child = function_flow(production, "openTreeFile")
        self.assertIn("trytree.registration.value.register(alloc)", child)
        peer = function_flow(
            (ROOT / "antfly/src/api/restore_peer_materialization.zig").read_text(),
            "step",
        )
        self.assertIn("artifact.verifierKey()", peer[peer.index("stepReader(") :])
        self.assertIn("&cipher.file", function_flow(production, "verifierKey"))
        primary = function_flow(
            (ROOT / "antfly/src/api/restore_vector_spool.zig").read_text(),
            "primaryCipher",
        )
        self.assertLess(
            primary.index("trywrapped.dependency.register(alloc)"),
            primary.index("materialization.writeAtomic("),
        )
        self.assertIn("trymaterial.takeRegistration()", primary)

    def test_storage_envelope_issuance_always_returns_the_wrapper_identity(self):
        embedded = ROOT / "antfly-embedded/src"
        record = (embedded / "common/secret_record.zig").read_text()
        owner = function_flow(record, "KeyEnvelope")
        self.assertNotIn("pubfnwrap(", owner)
        self.assertIn("!SealedEnvelope{", owner)
        self.assertIn(".dependency=dependency", owner)
        self.assertIn("actual.eql(issued.dependency)", owner)
        self.assertIn("timing_safe.eql(", owner)
        cipher = (embedded / "storage/lite/file_cipher.zig").read_text()
        self.assertIn(
            'if(!@import("builtin").is_test)@compileError(',
            function_flow(cipher, "wrap"),
        )
        self.assertIn(
            'if(!@import("builtin").is_test)@compileError(',
            function_flow(cipher, "unlock"),
        )
        managed = (embedded / "storage/lsm_backend/managed_directory.zig").read_text()
        swapped = function_flow(managed, "rewrap")
        self.assertIn("backend.directory_key_dependency=wrapped.dependency", swapped)
        self.assertNotIn("fromAuthenticated", swapped)
        replacement = (
            (
                embedded / "common/lake_cache_key.zig",
                "tryenvelope.verifyIssued(fresh,&master)",
            ),
            (
                embedded / "storage/lite/protected_documents.zig",
                "tryowner.verifyIssued(issued,key)",
            ),
            (
                ROOT / "antfly/src/serverless/artifacts/fs_store.zig",
                "tryenvelope.verifyIssued(issued,&mount.key)",
            ),
        )
        for path, check in replacement:
            with self.subTest(owner=path.name):
                self.assertIn(check, "".join(t.value for t in tokens(path.read_text())))

    def test_encrypted_primary_donors_and_recipients_keep_distinct_receipts(self):
        embedded = ROOT / "antfly-embedded/src"
        key = (embedded / "common/directory_key.zig").read_text()
        self.assertIn(
            "opened.registration=trydependency.register(alloc)",
            function_flow(key, "open"),
        )
        self.assertIn(
            'if(!@import("builtin").is_test)@compileError(', function_flow(key, "wrap")
        )
        transfer = (embedded / "storage/db/managed_primary_transfer.zig").read_text()
        portable = function_flow(transfer, "init")
        self.assertIn("trymaterial.wrapTracked(", portable)
        self.assertIn(".source_registration=trycurrent.takeRegistration()", portable)
        self.assertIn(".recipient=wrapped,", portable)
        streaming = function_flow(transfer, "initParsed")
        self.assertIn("tryold.material.takeRegistration()", streaming)
        self.assertIn(".recipient=wrapped,", streaming)
        verified = function_flow(transfer, "createDestination")
        self.assertIn("dependency.eql(wrapped.dependency)", verified)
        self.assertIn("trykeys.unlock(destination,wrapped.encoded,", verified)

    def test_cache_constructors_require_storage_policy_before_disk_access(self):
        node = (
            (ROOT / QUERY_CACHE)
            .read_text()
            .split("pub const QueryCache = struct", 1)[1]
        )
        admission = function_flow(node, "open")
        self.assertIn(
            ".node=>|node|if(node)|config|config.allowsPlaintextQueryCache()elsefalse,",
            admission,
        )
        self.assertLess(admission.index("if(!allowed)"), admission.index("returnnull;"))
        self.assertLess(
            admission.index("returnnull;"), admission.index("initWithConfig(")
        )
        self.assertNotIn("pub fn initWithConfig(", node)
        self.assertIn(
            'if(!@import("builtin").is_test)@compileError(', function_flow(node, "init")
        )
        bootstrap = (ROOT / "antfly/src/serverless/runtime/bootstrap.zig").read_text()
        start = function_flow(bootstrap, "openQueryCache")
        self.assertIn(
            "if(cfg.node_config==nullandcfg.native_location==null).standaloneelse.{.node=cfg.node_config}",
            start,
        )
        self.assertIn("QueryCache.open(alloc,root,owner,", start)

        query = ROOT / "antfly-embedded/src/serverless/query"
        serving = (query / "lake_serving_cache.zig").read_text()
        self.assertIn(
            "initWithPolicyAndResources(io,root,self.persistence,policy,coordinated)",
            function_flow(serving, "initializePersistent"),
        )
        lake = (query / "lake_parquet_rowgroup.zig").read_text()
        resources = lake.split(
            "pub const PersistentObjectRangeCacheResources = struct", 1
        )[1].split("\n};", 1)[0]
        self.assertNotIn("keyring", resources)
        cache = lake.split("pub const PersistentObjectRangeCache = struct", 1)[1]
        for name in ("init", "initWithDurability"):
            self.assertIn(
                'if(!@import("builtin").is_test)@compileError(',
                function_flow(cache, name),
            )
        opening = function_flow(cache, "initWithPolicyAndResources")
        self.assertIn("persistence:Persistence,", opening)
        self.assertLess(
            opening.index(".memory_only=>returnerror.LakeCacheEncryptionRequired,"),
            opening.index("state.initializeInventory(keyring_path)"),
        )
        self.assertIn(
            ".encrypted=>|path|if(path.len==0)returnerror.LakeCacheEncryptionRequiredelsepath,",
            opening,
        )
        disk = function_flow(cache, "initializeInventory")
        self.assertLess(
            disk.index("self.owner_lock="),
            disk.index("dir.statFile(io,cache_key_mount.basename,"),
        )
        self.assertLess(
            disk.index("returnerror.LakeCacheEncryptionRequired;"),
            disk.index("self.restoreInventoryCheckpoint("),
        )

    def test_lake_cache_keys_use_fixed_size_envelopes(self):
        path = ROOT / "antfly-embedded/src/common/lake_cache_key.zig"
        production = path.read_text().split('\ntest "', 1)[0]
        self.assertEqual(list(record_operations(production)), ["KeyEnvelope"])

    def test_direct_and_aliased_record_operations(self):
        source = """
        const records = @import("../common/secret_record.zig");
        const alias = records;
        const read = alias.@"open";
        test "malformed key fixture" {
            if (true) _ = records.seal;
        }
        const write = @import("../common/secret_record.zig").seal;
        test { _ = alias.open; }
        const envelope = local.common_secret_record.KeyEnvelope;
        const qualified: type = local.common_secret_record;
        const bounded = qualified.KeyEnvelope;
        // records.open
        try db.open();
        """
        self.assertEqual(
            list(record_operations(source)),
            ["open", "seal", "KeyEnvelope", "KeyEnvelope"],
        )


class ScratchPolicy(unittest.TestCase):
    def test_standby_seed_files_use_private_creation_and_copy(self):
        root = ROOT / "antfly/src/storage/hot_standby"
        creation = {
            "createFile",
            "createFileAbsolute",
            "createFileAtomic",
            "copyFile",
            "writeFile",
        }
        found = []
        runtime = (ROOT / "antfly/src/data/runtime.zig").read_text()
        capture = function_flow(runtime, "prepareDefaultHotStandbySeedSnapshot")
        self.assertIn("seed_files.atomic(io,topology_path,.create)", capture)
        auth = function_flow((root / "seed_topology.zig").read_text(), "writeAuthFile")
        self.assertIn(".atomic(io,path,.create)", auth)
        self.assertIn(
            "writeAuthArtifact(alloc,io,&writer.interface,keyring,generation,body)",
            auth,
        )
        extensions = function_flow(runtime, "captureHotStandbySeedExtensionArtifacts")
        self.assertIn("seed_files.copy(io,source_path,destination_path)", extensions)
        for method in creation:
            self.assertNotIn(f".{method}(", capture + extensions)
        for path in root.glob("seed_*.zig"):
            for function, method in operations(path.read_text(), creation):
                found.append((path.name, function, method))
        self.assertCountEqual(
            found,
            [
                ("seed_files.zig", "atomic", "createFileAtomic"),
                ("seed_files.zig", "copy", "copyFile"),
                ("seed_materialization.zig", "writeNewFileDurably", "createFile"),
                # Fixture setup deliberately exercises older filesystem modes.
                ("seed_capture.zig", "writeTestFile", "createFile"),
                ("seed_activation.zig", "prepareTestStagingWithBinding", "createFile"),
                ("seed_activation.zig", "prepareMaterializedTestStaging", "createFile"),
            ],
        )
        policy = (root / "seed_files.zig").read_text()
        for operation in ("atomic", "copy"):
            self.assertIn(".permissions=permissions", function_flow(policy, operation))
        materialize = (root / "seed_materialization.zig").read_text()
        self.assertIn(
            ".permissions=seed_files.permissions",
            function_flow(materialize, "writeNewFileDurably"),
        )

    def test_only_reviewed_adapters_may_grant_host_scratch(self):
        # Every provider defaults to no filesystem staging. Keep overrides
        # confined to reviewed adapters, even if a future backend lives outside
        # the storage package. Check both table literals and later assignments.
        methods = {"allow_scratch_fallback", "private_scratch_directory"}
        actual = Counter()
        for module in ("antfly", "antfly-embedded"):
            for path in (ROOT / module / "src").rglob("*.zig"):
                source = path.read_text()
                if not any(name in source for name in methods):
                    continue
                for _, method in operations(source, methods):
                    actual[path.relative_to(ROOT).as_posix(), method] += 1
        storage = "antfly-embedded/src/storage/"
        adapter = storage + "lsm_backend/storage_io.zig"
        hook = "private_scratch_directory"
        resolve = function_flow((ROOT / adapter).read_text(), "privateScratchDirectory")
        self.assertLess(
            resolve.index(
                'returnBoundaryAbi.call("private_scratch_directory",self.boundary_dispatch,directory,.{self.ptr})catchnull;'
            ),
            resolve.index("self.vtable.allow_scratch_fallback"),
        )
        self.assertEqual(
            actual,
            Counter(
                {
                    # One policy read and the IoStorage, evented and threaded grants.
                    (adapter, "allow_scratch_fallback"): 4,
                    (adapter, hook): 1,
                    (storage + "lite/index_storage.zig", hook): 1,
                    (storage + "native_bundle_storage.zig", hook): 1,
                    (storage + "host_file_storage.zig", hook): 1,
                    (storage + "lsm_backend/scratch_storage.zig", hook): 1,
                    ("antfly/src/api/lake_index_native_files.zig", hook): 1,
                }
            ),
        )

    def test_catalog_writes_require_storage_review(self):
        catalog = ROOT / "antfly-embedded/src/storage/db/catalog"
        # Only ordinary selection and a fully verified native restore may
        # choose a physical format for the final authenticated pointer.
        source = (catalog / "index_manager.zig").read_text()
        writer = "writeCertifiedIndexRootPointer"
        self.assertCountEqual(
            operations(source, {writer}, bare={writer}),
            [
                ("writeActiveIndexRootPointer", writer),
                ("publishRestoredNativePhysicalGeneration", writer),
            ],
        )
        restore = function_flow(source, "publishRestoredNativePhysicalGeneration")
        self.assertLess(
            restore.index("trymanager.hasNativePostingAuthority(shadow_index_path,"),
            restore.index("trymanager." + writer + "("),
        )
        methods = OPERATOR_IO | {"createFilePortable", "openFilePortable", "setLength"}
        actual = Counter(
            (path.relative_to(catalog).as_posix(), function, method)
            for path in catalog.rglob("*.zig")
            for function, method in operations(
                path.read_text(), methods, bare={"writeFileAtomicallyDurable"}
            )
        )
        reviewed = [
            # Storage adapter and existing mapped-segment accounting.
            (None, "NativeStorage"),
            *[("initBound", "NativeStorage")] * 3,
            ("snapshotTextMemoryAttributionWithDetail", "mmap"),
            # Directory marker, repair PID and authenticated root pointer.
            ("createGenerationDirectory", "writeFileAbsolute"),
            ("markRepairShadow", "writeFileAbsolute"),
            ("writeCertifiedIndexRootPointer", "writeFileAbsolute"),
            ("writeCertifiedIndexRootPointer", "writeFileAtomicallyDurable"),
            ("writeRepairShadowInProgressMarker", "writeFileAtomicallyDurable"),
            ("writeFileAtomicallyDurable", "createFilePortable"),
            ("writeFileAtomicallyDurable", "writer"),
            # Test-only helpers outside Zig test blocks.
            ("installEmptyLiteDenseV2Fixture", "writeFileAbsolute"),
            ("checkRestoredNativeGeneration", "writeFile"),
            *[("checkRestoredNativeGeneration", "writeFileAtomicallyDurable")] * 2,
            *[("exerciseTextMergeFileProvenance", "writePositionalAll")] * 2,
            ("exerciseSplitMatrix", "NativeStorage"),
            ("exerciseSplitMatrix", "openFile"),
        ]
        expected = Counter(("index_manager.zig", f, m) for f, m in reviewed)
        self.assertEqual(
            actual,
            expected,
            f"New catalog I/O {actual - expected}. Removed {expected - actual}",
        )

    def test_text_spools_share_index_scratch_policy(self):
        storage = ROOT / "antfly-embedded/src/storage"
        index = storage / "db/catalog/index_manager.zig"
        methods = {"privateScratchDirectory", "authenticatedScratchDirectory"}
        self.assertEqual(
            list(operations(index.read_text(), methods)),
            [("textBuildSpoolDirectory", "authenticatedScratchDirectory")],
        )
        persistent = (storage / "persistent.zig").read_text()
        self.assertEqual(
            list(operations(persistent, {"authenticatedScratchDirectory"})),
            [("mergeScratch", "authenticatedScratchDirectory")],
        )

    def test_portable_schema_history_uses_authenticated_records(self):
        source = (ROOT / "antfly-embedded/src/storage/schema_spool.zig").read_text()
        methods = OPERATOR_IO | {
            "readPositionalAll",
            "readStreaming",
            "sealAt",
            "openAt",
            "FileCipher",
            "RecordFile",
            "fileForTest",
        }
        self.assertEqual(list(operations(source, methods)), [(None, "RecordFile")])

    def test_portable_export_and_data_sync_use_authenticated_scratch(self):
        methods = OPERATOR_IO | {
            "ArchiveScratch",
            "readPositionalAll",
            "initScratch",
            "fileForTest",
        }
        export = ROOT / "antfly-embedded/src/storage/portable_backup.zig"
        self.assertEqual(
            list(operations(export.read_text(), methods)), [(None, "ArchiveScratch")]
        )
        sync = ROOT / "antfly/src/standalone/data_sync.zig"
        self.assertCountEqual(
            operations(sync.read_text(), methods),
            [
                (None, "ArchiveScratch"),
                ("syncJsonAlloc", "writer"),  # temporary archive stream
                ("syncJsonAlloc", "initScratch"),
                ("syncJsonAlloc", "openFile"),
                ("syncJsonAlloc", "openFile"),
                ("syncJsonAlloc", "openFile"),
                ("fileDigest", "readPositionalAll"),
            ],
        )

    def test_lite_promotion_and_portable_input_use_pinned_scratch(self):
        storage = ROOT / "antfly-embedded/src/storage/lite/restore_staging.zig"
        methods = WRITERS | {
            "createFilePortable",
            "copyFileAndHashCancellable",
            "fileForTest",
            "writer",
            "initScratch",
        }
        self.assertCountEqual(
            operations(storage.read_text(), methods),
            [
                ("reader", "initScratch"),
                ("exportPromotion", "writer"),
                # These writes belong to the configured destination repository.
                ("publishIndexedNativeShard", "createFilePortable"),
                ("publishIndexedNativeShard", "writePositionalAll"),
                ("encryptPreflightFixture", "writeFile"),
            ],
        )

    def test_backup_keyring_imports_share_generation_binding(self):
        methods = {
            "initForPortableImport",
            "initForKeyInspection",
            "initUnderSharedLock",
        }
        observed = []
        for package in ("antfly", "antfly-embedded"):
            for path in (ROOT / package / "src").rglob("*.zig"):
                source = path.read_text()
                if not any(method in source for method in methods):
                    continue
                observed.extend(
                    (path.relative_to(ROOT).as_posix(), owner, method)
                    for owner, method in operations(source, methods)
                )
        common = "antfly-embedded/src/common/backup_files.zig"
        self.assertCountEqual(observed, [(common, "openIndexed", m) for m in methods])
        staging = ROOT / "antfly-embedded/src/storage/lite/restore_staging.zig"
        self.assertCountEqual(
            operations(staging.read_text(), {"openIndexed"}),
            [
                ("inspectInput", "openIndexed"),
                ("stageAfbRestoreBackupWithOptions", "openIndexed"),
            ],
        )

    def test_embedded_file_restore_shares_verified_stream_staging(self):
        capi = ROOT / "antfly-embedded/src/capi"
        archive = (capi / "database_backup.zig").read_text()
        db = (capi / "db.zig").read_text()
        # Keep both file entry points off the in-memory parser. A mapping
        # also retains the input working set during full archive scans.
        whole_file = {
            "mmap",
            "createMemoryMap",
            "readFileAlloc",
            "allocRemaining",
            "readToEndAlloc",
        }
        self.assertEqual(list(operations(archive, whole_file)), [])
        mounted = function_flow(db, "importArchiveFile")
        self.assertEqual(list(operations(mounted, whole_file)), [])
        self.assertIn(".PlainInput", mounted)
        self.assertIn(".pin=.{.plain=digest}", mounted)
        self.assertEqual(mounted.count("importDatabaseImage("), 2)
        self.assertEqual(mounted.count("&archive.archive"), 2)
        for suffix in ("Directory", "LiteFile"):
            entry = function_flow(db, "restorePortableBackupPathTo" + suffix)
            self.assertIn(".PlainInput", entry)
            self.assertIn("&backup.archive", entry)
            self.assertEqual(list(operations(entry, whole_file)), [])
        # AFB checksums cannot authorize managed records. Both transports
        # must finish verification before staged index activation.
        stream = archive[archive.index("pub const StreamArchive = struct") :]
        self.assertIn("self.has_managedandsource==null", function_flow(stream, "init"))
        self.assertIn("tryarchive.finish()", function_flow(archive, "stageStream"))
        self.assertIn(
            ".activateStream(", function_flow(db, "restorePortableSourceToLiteFile")
        )
        self.assertIn("!archive.verified", function_flow(archive, "populate"))
        finish = function_flow(stream, "finish")
        for check in (
            "&expected",
            "authorityTag(",
            "self.nextFrame(",
            "readSliceShort(",
            "self.hash.update(&digest)",
            "&self.hash.finalResult()",
            "&ciphertext.hash.finalResult()",
        ):
            self.assertLess(finish.index(check), finish.index("self.verified=true"))
        lite = function_flow(archive, "activateStream")
        self.assertLess(
            lite.index("stageStream("), lite.index("activateUnpublishedLite(")
        )
        directory = function_flow(db, "restoreDatabaseArchiveToDirectory")
        # A staged directory has the same replay boundary as Lite. No
        # worker may capture the old catalog before the private rebuild.
        configure = directory.index(".configureUnpublishedIndexes(&options,")
        opened = directory.index(".DB.open(alloc,staged.path(),options)")
        self.assertLess(directory.index(".stageStream("), configure)
        self.assertLess(configure, opened)
        self.assertLess(opened, directory.index(".populate("))
        child = function_flow(archive, "populateImage")
        configure_child = child.index(
            "if(action!=.stage)lite_restore.configureUnpublishedIndexes(&opts,action==.activate)"
        )
        self.assertLess(configure_child, child.index(".DB.open(alloc,child_path,opts)"))

    def test_cli_exports_share_one_deadline_through_archive_publication(self):
        embedded = ROOT / "antfly-embedded/src"
        server = (ROOT / "antfly/src/cmd/cli/backup.zig").read_text()
        export = function_flow(server, "writeBundleFromLocalBackup")
        self.assertEqual(export.count("LocalBudget.init("), 1)
        self.assertIn("archive_cipher,budget.token())", export)
        self.assertIn("&manifest,&budget)", export)
        self.assertIn(
            "directoryArtifactIntegrityAllocWithIdentityAndCancellation(", export
        )
        self.assertIn("&identity,budget.token())", export)
        self.assertGreaterEqual(export.count(".cancellation=budget.token()"), 2)
        portable = function_flow(server, "publishPortableBackup")
        self.assertIn("companion,budget.token())", portable)
        lite = (embedded / "cmd/lite.zig").read_text()
        backup = function_flow(lite, "backupWithFileKey")
        self.assertEqual(backup.count(".cancellation=budget.token()"), 2)
        self.assertIn("&limited.interface,budget.token())", backup)
        for name in ("exportSingleTableArchive", "validateLiteExport"):
            self.assertIn(".cancellation=cancellation", function_flow(lite, name))
        files = (embedded / "common/backup_files.zig").read_text()
        archive = files.split("pub const ArchiveOutput = struct", 1)[1]
        commit = function_flow(archive, "commit")
        self.assertIn("constcancellation=self.options.cancellation;", commit)
        self.assertIn("self.staged.file,cancellation)", commit)
        self.assertIn("replaceChecked(self.io,generation,cancellation)", commit)
        self.assertIn("publishChecked(self.io,cancellation,companion)", commit)

    def test_lite_archive_exports_stream_to_private_staging_before_publication(self):
        source = (ROOT / "antfly-embedded/src/cmd/lite.zig").read_text()
        body = function_flow(source, "backupWithFileKey")
        self.assertNotIn("Writer.Allocating", body)
        self.assertNotIn("writeFileAtomically(", body)
        self.assertEqual(body.count("exportSingleTableArchive("), 2)
        for steps in (
            (
                "archive.begin(",
                ".sealed=",
                "exportSingleTableArchive(allocator,&lite,writer,budget.token())",
                "archive.commit(",
            ),
            (
                ".replace_plaintext=",
                ".validate=validateLiteExport",
                "LimitedWriter.init(writer,",
                "&limited.interface",
                "archive.commit(",
            ),
        ):
            start = body.index(steps[0])
            positions = [body.index(step, start) for step in steps]
            self.assertEqual(positions, sorted(positions))
        self.assertIn(
            "validatePortableFileWithLimits(",
            function_flow(source, "validateLiteExport"),
        )

    def test_new_archive_files_have_an_explicit_policy_and_one_publication_gate(self):
        embedded = ROOT / "antfly-embedded/src"
        common = (embedded / "common/backup_files.zig").read_text()
        self.assertNotIn("pub const StagedOutput", common)
        output = common.split("pub const ArchiveOutput = struct", 1)[1]
        begin = function_flow(output, "begin")
        self.assertIn("protection:Protection,", begin)
        self.assertIn("switch(protection)", begin)
        self.assertIn("codec.Sealer.initWithCipher(", begin)
        self.assertIn("return&self.sealer.?.interface", begin)
        commit = function_flow(output, "commit")
        for boundary in ("replaceChecked", "publishChecked"):
            steps = [
                commit.index(pattern)
                for pattern in (
                    "self.finished=true",
                    "cancellation.check()",
                    "archive.finish()",
                    "archive.completedDependency()",
                    "self.sink.end()",
                    "expected.bytes!=bytes",
                    "self.staged." + boundary + "(",
                )
            ]
            self.assertEqual(steps, sorted(steps))
        self.assertLess(commit.index("tryvalidate("), commit.index("replaceChecked("))
        for boundary, publish in (
            ("replaceChecked", "Dir.rename("),
            ("publishChecked", "linkTemporaryFile("),
        ):
            body = function_flow(output, boundary)
            self.assertLess(
                body.index("finishWriting("), body.rindex("cancellation.check()")
            )
            self.assertLess(body.rindex("cancellation.check()"), body.index(publish))
        for path, function, policy in (
            (
                embedded / "capi/database_backup.zig",
                "exportPlainFile",
                ".replace_plaintext=",
            ),
            (embedded / "capi/database_backup.zig", "exportEncryptedFile", ".sealed="),
            (embedded / "storage/db/db.zig", "writeEncryptedFile", ".sealed="),
            (
                embedded / "storage/write.zig",
                "exportPortableBackupFileWithSource",
                ".replace_plaintext=",
            ),
            (
                embedded / "storage/lite/restore_staging.zig",
                "publishDirectPortableShard",
                ".digest=.{.verify=",
            ),
            (
                ROOT / "antfly/src/cmd/cli/backup.zig",
                "writeBundleFromLocalBackup",
                ".sealed=",
            ),
        ):
            with self.subTest(function=function):
                body = function_flow(path.read_text(), function)
                self.assertIn(".ArchiveOutput", body)
                self.assertIn(policy, body)
                self.assertLess(body.index(".begin("), body.index(".commit("))
                for raw in (
                    ".file.writer(",
                    ".staged.",
                    "Sealer.init",
                    "writePositionalAll(",
                    ".createFile",
                ):
                    self.assertNotIn(raw, body)

    def test_verified_restores_share_private_publication_after_identity_and_owner_checks(
        self,
    ):
        source = (ROOT / "antfly-embedded/src/api/backups.zig").read_text()
        download = source.split("const VerifiedDownload = struct", 1)[1]
        self.assertIn("transfer.stageDownload(", function_flow(download, "init"))
        self.assertIn("self.staged.deinit(", function_flow(download, "deinit"))
        publish = function_flow(download, "publish")
        self.assertLess(
            publish.index("file.sync("), publish.rindex("self.cancellation.check()")
        )
        self.assertLess(
            publish.rindex("self.cancellation.check()"),
            publish.index("transfer.publishDownload("),
        )
        for name in (
            "copyFileFromLocationVerifiedUsingIo",
            "copyFileVerified",
            "copySmallFileVerified",
        ):
            with self.subTest(copy=name):
                body = function_flow(source, name)
                self.assertIn("VerifiedDownload.init(", body)
                self.assertIn("deferdownload.deinit()", body)
                if name == "copyFileFromLocationVerifiedUsingIo":
                    verifier = function_flow(source, "verifyOpenFileContents")
                    self.assertLess(
                        verifier.index("hashFileContentsStreaming("),
                        verifier.index("verifyCopyHash("),
                    )
                    self.assertIn(".destination=destination", verifier)
                    check = "tryverifyOpenFileContents(io,source,source_stat,download.staged.file,expected_sha256,cancellation)"
                else:
                    check = "tryverifyCopyHash("
                self.assertLess(body.index(check), body.index("download.publish()"))
                self.assertNotIn("deleteFile(", body)
                self.assertNotIn("createPrivate(", body)

    def test_restore_workers_check_the_dispatched_owner_while_storage_is_in_flight(
        self,
    ):
        source = (ROOT / "antfly/src/api/http_server.zig").read_text()
        state = function_flow(source, "restoreAttemptState")
        self.assertLess(
            state.index(
                "restoreWorkerAuthorityCurrent(token.worker.owner_id,token.worker.leadership_term)"
            ),
            state.index("restore_job_store.attemptState("),
        )
        for owner, probe in (
            ("StagedRestoreControl", "canceled"),
            ("RestoreRepairCancellation", "isCancelled"),
        ):
            body = source.split(f"const {owner} = struct", 1)[1]
            self.assertIn(
                "restoreAttemptState(self.restore)", function_flow(body, probe)
            )
        worker = function_flow(source, "runRestoreJob")
        self.assertIn(".worker=worker", worker)
        self.assertLess(
            worker.index("guard.acquireControlled("),
            worker.index("restore_job_store.beginAttempt("),
        )

    def test_catalog_restore_reuses_the_caller_budget_on_every_retry(self):
        base = ROOT / "antfly/src/api"
        source = (base / "http_server.zig").read_text()
        retry = function_flow(source, "restoreMetadataTableWithRetry")
        self.assertEqual(retry.count("boundedBackupRequest("), 1)
        self.assertLess(
            retry.index("boundedBackupRequest("), retry.index("while(true)")
        )
        self.assertIn("self.source.restoreTable(alloc,request,", retry)
        self.assertNotIn("sleepNs(", retry)
        self.assertIn("distributedRestoreIntentState(", retry)
        self.assertIn("sleepNsCancellable(", retry)
        status = (base / "status_source.zig").read_text()
        self.assertIn(
            ".restore_table=Tables.restoreTableWithContext,",
            "".join(t.value for t in tokens(status)),
        )
        self.assertIn(
            ".{self.ptr,alloc,request,table_name,",
            function_flow(status, "restoreTable"),
        )

    def test_restore_admission_carries_owner_checkpoints_through_identity_receipts(
        self,
    ):
        base = ROOT / "antfly/src/api"
        http = (base / "http_server.zig").read_text()
        admission = "readClusterManifestForRestoreAdmissionWithCacheAndCancellation"
        request = function_flow(http, "executePublicClusterRestoreWithCancellation")
        self.assertIn(admission + "(", request)
        self.assertIn(
            "repair_cancellation", request.split(admission + "(", 1)[1].split(")", 1)[0]
        )
        backups = (base / "backups.zig").read_text()
        work = function_flow(backups, admission)
        verify = function_flow(
            backups,
            "verifyTableBackupArtifactsIntegrityAtLocationWithCacheAndCancellation",
        )
        fence = function_flow(backups, "recordArtifactVerificationReceiptAfterFence")
        for caller, callee in (
            (work, "readClusterManifestFromLocationDecoded"),
            (work, "validateCurrentGoRestoreAdmission"),
            (verify, "artifactVerificationCacheKey"),
            (verify, "recordArtifactVerificationReceiptAfterFence"),
            (fence, "artifactVerificationCacheKey"),
        ):
            args = caller.split(callee + "(", 1)[1].split(")", 1)[0]
            self.assertIn("cancellation", args, callee)
        self.assertLess(
            fence.index("artifactVerificationCacheKey("), fence.index("cache.record(")
        )
        # A blocked transport polls this frequently. The in-memory observation
        # must not allocate and decode an entire persisted job on each probe.
        probe = function_flow((base / "restore_jobs.zig").read_text(), "attemptState")
        self.assertIn("self.jobs.getPtr(job_id)", probe)
        self.assertNotIn(".encoded", probe)
        self.assertNotIn("parse", probe)

    def test_object_store_downloads_publish_from_private_staging(self):
        base = ROOT.parent / "lib/objectstore/src"
        transfer = (base / "transfer.zig").read_text()
        client = (base / "client.zig").read_text()
        filesystem = (base / "filesystem.zig").read_text()
        create = {"createFile", "createFileAbsolute", "createFileAtomic", "writeFile"}
        self.assertCountEqual(operations(client, create), [])
        self.assertCountEqual(
            operations(filesystem, create),
            [("lockObject", "createFile"), ("lockObject", "createFileAbsolute")],
        )
        self.assertCountEqual(
            operations(transfer, create),
            [
                ("stageDownload", "createFileAtomic"),
                ("createUploadStage", "createFile"),
            ],
        )
        self.assertIn(
            "private_permissions:std.Io.File.Permissions=.fromMode(0o600)",
            "".join(t.value for t in tokens(transfer)),
        )
        for name in ("stageDownload", "createUploadStage"):
            self.assertIn(
                ".permissions=private_permissions", function_flow(transfer, name)
            )
        publish = function_flow(transfer, "publishDownload")
        self.assertLess(
            publish.index("token.check()"), publish.index("file.replace(io)")
        )
        for source, name in (
            (client, "getFileWithIo"),
            (client, "downloadFile"),
            (filesystem, "streamVerifiedObjectToFile"),
        ):
            body = function_flow(source, name)
            self.assertLess(
                body.index("transfer.stageDownload("), body.index("deferstaged.deinit(")
            )
            self.assertLess(
                body.index("deferstaged.deinit("),
                body.index("transfer.publishDownload("),
            )
        native = function_flow(filesystem, "streamVerifiedObjectToFile")
        self.assertLess(
            native.index("error.ChecksumMismatch"),
            native.index("transfer.publishDownload("),
        )
        # Prefix enumeration and worker batches must both keep the caller's
        # fallible admission callback on the owning task.
        backups = (ROOT / "antfly-embedded/src/api/backups.zig").read_text()
        download = function_flow(
            backups, "downloadDirectoryRecursiveWithPageSizeAndCancellation"
        )
        self.assertIn(".getPrefixWithControl(", download)
        self.assertIn(".owner=cancellation", download)
        self.assertIn("control.check()", function_flow(filesystem, "getPrefix"))
        flush = function_flow(
            backups[backups.index("const DirectoryTransfer = struct") :], "flush"
        )
        self.assertLess(
            flush.index("self.owner.check()"), flush.index(".parallel.forEach(")
        )
        self.assertLess(
            flush.index(".parallel.forEach("), flush.rindex("self.owner.check()")
        )

    def test_remote_backup_metadata_uses_provider_revisions(self):
        # Conditional metadata updates go through compareAndPut / compareAndDelete.
        # A provider may require a generation even when its ETag has not changed.
        raw = {
            "putObject",
            "putObjects",
            "putFile",
            "putFileWithIo",
            "putSource",
            "deleteObject",
            "deleteObjectTracked",
            "if_match_etag",
            "if_none_match",
        }
        api = ROOT / "antfly/src/api"
        clustered = (api / "backups.zig").read_text()
        self.assertCountEqual(
            operations(clustered, raw),
            [
                ("putBlobFromFile", "putSource"),
                ("putBlobFromFile", "if_none_match"),
            ],
        )
        upload = function_flow(clustered, "putBlobFromFile")
        self.assertIn(".if_none_match=true,", upload)
        # A source pathname can be replaced after hashing. Require the
        # provider to read from the same verified file descriptor.
        checkpoints = [
            "varpinned=tryobject_storage.FileUploadSource.init(io,source);",
            "constinitial_source_stat=pinned.initial;",
            "tryverifyOpenFileContents(io,source,initial_source_stat,null,sha256,self.cancellation);",
            "store.client.putSource(store.bucket,key,pinned.source(),",
            "localArtifactStatsEqual(initial_source_stat,trycurrent_source.stat(io))",
        ]
        positions = [upload.index(checkpoint) for checkpoint in checkpoints]
        self.assertEqual(positions, sorted(positions))
        self.assertCountEqual(
            operations((api / "backup_cohort_driver.zig").read_text(), raw), []
        )
        # Validate the exact attempt before touching its progress. A remote
        # delete must use the provider revision obtained with that body.
        for name in (
            "deleteClusterBackupAttemptMarkerFromBackupRoot",
            "deleteClusterBackupAttemptMarkerWithRoot",
        ):
            removal = function_flow(clustered, name)
            self.assertIn("requireSameAttemptMarker(", removal, name)
            if name.endswith("WithRoot"):
                operations_in_order = (
                    ".getObject(",
                    "requireSameAttemptMarker(",
                    "current.metadata.writeRevision()",
                    "deleteClusterWriterLeaseScanCursorWithRoot(",
                    ".compareAndDelete(store.bucket,key,revision,",
                )
                positions = [removal.index(item) for item in operations_in_order]
                self.assertEqual(positions, sorted(positions))
            else:
                self.assertLess(
                    removal.index("requireSameAttemptMarker("),
                    removal.index("deleteFileDurablyFromBackupRoot("),
                )
        # Only shared unguarded I/O, streaming payloads and conditional *reads*
        # use raw provider methods. Lease mutations must never use a read ETag.
        embedded = (ROOT / "antfly-embedded/src/api/backups.zig").read_text()
        self.assertCountEqual(
            operations(embedded, raw),
            [
                ("writeBytesWithCancellation", "putObject"),
                ("deleteSuffixWithCancellation", "deleteObject"),
                ("run", "deleteObjectTracked"),
                ("writeFile", "putFileWithIo"),
                ("readKeyBytesAllocLimited", "if_match_etag"),
                ("readKeyBytesAllocLimited", "if_match_etag"),
                ("uploadSource", "putSource"),
                ("run", "putFileWithIo"),
            ],
        )

    def test_filesystem_backup_publication_uses_private_staging(self):
        common = ROOT / "antfly-embedded/src/common/backup_files.zig"
        creation = {
            "createFile",
            "createFileAbsolute",
            "createFileAtomic",
            "createFilePortable",
            "atomicFile",
            "writeFile",
        }
        self.assertCountEqual(
            operations(common.read_text(), WRITERS | creation),
            [("createPrivate", "createFile"), ("stage", "createFileAtomic")],
        )
        staged = common.read_text().split("const StagedOutput = struct", 1)[1]
        opening = function_flow(staged, "createPrivate")
        self.assertLess(
            opening.index("Publication.requireSeparateOutput("),
            opening.index("Publication.createPrivate("),
        )
        # The shared stage checks mounted paths again immediately before
        # replacement. A no-replace stage cannot be promoted to replacement.
        replacing = function_flow(common.read_text(), "replaceChecked")
        checks = [
            replacing.index(expr)
            for expr in (
                "replacement_inputsorelsereturnerror.InvalidArgument",
                "self.finishWriting(",
                "Publication.requireSeparateOutput(",
                "Dir.rename(",
                "syncDirectoryHandlePortable(",
            )
        ]
        self.assertEqual(checks, sorted(checks))
        archive = ROOT / "antfly-embedded/src/capi/database_backup.zig"
        self.assertCountEqual(
            operations(
                archive.read_text(),
                creation | {"createReplacement", "replaceVerified", "createPrivate"},
            ),
            [
                # Managed restore creates a new encrypted child in its private generation.
                ("stageManaged", "createPrivate"),
            ],
        )
        # Mutable control records use a locked rename. Immutable publications
        # must use the same no-replace commit even for streamed payloads.
        for package, expected in (
            (
                "antfly-embedded",
                [
                    ("publishFileIfAbsent", "writeIfAbsent"),
                ],
            ),
            (
                "antfly",
                [
                    ("writeFileToBackupRootIfAbsentWithCancellation", "writeIfAbsent"),
                    ("copyFileToBackupRootIfAbsentLocked", "stage"),
                    ("copyFileToBackupRootIfAbsentLocked", "commit"),
                    # Object-store transport, outside filesystem publication.
                    ("copyFileToLocationUsingIoWithCancellation", "writeFile"),
                    ("renameLocalBackupAttemptReclaimTicket", "rename"),
                    (
                        "replaceFileInBackupRootUnderHeldLockWithHookAndCancellation",
                        "rename",
                    ),
                    ("replaceFileFromBackupStagingDirUnderHeldLockWithHook", "rename"),
                ],
            ),
        ):
            source = (ROOT / package / "src/api/backups.zig").read_text()
            methods = creation | {
                "writeIfAbsent",
                "stage",
                "commit",
                "rename",
                "renameAbsolute",
            }
            self.assertCountEqual(operations(source, methods), expected, package)
            shared = {"stage", "commit", "writeIfAbsent"}
            self.assertCountEqual(
                operations(source, shared, receiver="Publication"),
                [(owner, method) for owner, method in expected if method in shared],
                package,
            )

    def test_native_manifest_ownership_ends_before_materialization(self):
        storage = ROOT / "antfly-embedded/src/storage"
        server = ROOT / "antfly/src"
        native = (storage / "db/native_backup.zig").read_text()
        decode = function_flow(native, "decodeManifestBytes")
        self.assertIn("raw.len>max_manifest_bytes", decode)
        self.assertIn(".allocate=.alloc_always", decode)
        owned = function_flow(native, "parseOwnedManifestBytes")
        self.assertLess(
            owned.index("deferalloc.free(raw)"), owned.index("trydecodeManifestBytes(")
        )
        self.assertLess(
            owned.index("trydecodeManifestBytes("),
            owned.index("returnvalidateDecodedManifest("),
        )
        for module, function in (
            ("db/native_backup.zig", "validateAndMaterializeWithCancellation"),
            ("backup_restore.zig", "applyManifestNativeRestore"),
            ("backup_bundle_io.zig", "loadOneNativeDigestInventory"),
            ("lite/restore_staging.zig", "inspectIndexedNativeBundle"),
            ("lite/restore_staging.zig", "inspectNativeShard"),
        ):
            with self.subTest(function):
                body = function_flow((storage / module).read_text(), function)
                self.assertIn("parseOwnedManifestBytes(", body)
                self.assertNotIn("parseManifestBytes(", body)
        materialization = (server / "api/restore_materialization.zig").read_text()
        verify = function_flow(materialization, "parsePinnedNativeManifest")
        self.assertLess(
            verify.index("requireNativeManifestDigest("),
            verify.index("native.parseOwnedManifestBytes("),
        )
        retain = function_flow(materialization, "retainPinnedNativeManifest")
        copy = retain.index("native.copyVerifiedManifest(")
        publish = retain.index("Dir.rename(")
        self.assertIn(
            "source.native_manifest_size_bytes,source.native_manifest_sha256",
            retain[copy:publish],
        )
        self.assertIn("trycancellation.check()", retain[copy:publish])
        self.assertIn("tryfs.syncDirPortable(", retain[publish:])
        for body in (
            function_flow(materialization, "stepWithBudget"),
            function_flow(
                (server / "storage/restore_owner.zig").read_text(),
                "publishSinglePassDecoder",
            ),
        ):
            self.assertIn("retainPinnedNativeManifest(", body)
            self.assertNotIn("parseManifestBytes(", body)
        decoder = function_flow(
            (server / "storage/restore_owner.zig").read_text(),
            "publishSinglePassDecoder",
        )
        self.assertLess(
            decoder.index("vector_spool.View.open("), decoder.index("&view.manifest")
        )
        self.assertLess(
            decoder.index("retainPinnedNativeManifest("),
            decoder.index("candidate.seal()"),
        )

    def test_native_bundle_inspection_and_restore_share_indexed_reads(self):
        storage = ROOT / "antfly-embedded/src/storage/lite/restore_staging.zig"
        methods = {
            "FileBundleIndex",
            "extractReaderToStagingDirectory",
            "extractNativeFileToStagingDirectory",
            "extractNativeFileToStagingDirectoryWithBase",
            "extractNativeFileToStagingDirectoryCancellable",
            "extractNativeFileToStagingDirectoryCancellableLimited",
            "uploadDirectoryRecursive",
        }
        self.assertCountEqual(
            [
                (owner, method)
                for owner, method in operations(storage.read_text(), methods)
                if owner in {"stageFileBundleRestore", "inspectAfb"}
                or method != "FileBundleIndex"
            ],
            [
                ("inspectAfb", "FileBundleIndex"),
                ("stageFileBundleRestore", "FileBundleIndex"),
            ],
        )

    def test_new_operator_writes_require_review(self):
        paths = {
            path
            for module in ("antfly", "antfly-embedded")
            for path in (ROOT / module / "src").rglob("*.zig")
            if "lake" in path.name
            or any(
                part.startswith(("lake", "sql")) or part in {"pgwire", "query"}
                for part in path.relative_to(ROOT).parts
            )
        }
        actual = Counter(
            (path.relative_to(ROOT).as_posix(), function, operation)
            for path in paths
            if not path.name.endswith("_test.zig")
            for function, operation in operations(path.read_text(), OPERATOR_IO)
        )
        expected = Counter(REVIEWED)
        self.assertEqual(
            actual,
            expected,
            "Use authenticated scratch for operator spills. "
            f"New writes {actual - expected}. Removed {expected - actual}",
        )

    def test_retained_queries_inherit_filesystem_protection(self):
        # Inode linking preserves the original representation. Keep direct
        # access confined to the repository's provider-approved link path
        # and the object adapter's local inventory and authenticated ranges.
        source = ROOT / "antfly/src"
        paths = {source / "serverless/artifacts/object_store.zig"}
        for base in (source / "api", source / "serverless"):
            paths.update(base.rglob("*lake*.zig"))
            paths.update(base.glob("lake*/**/*.zig"))
            paths.update(base.rglob("native_query*.zig"))
        methods = {
            "hardLink",
            "linkat",
            "linkableMount",
            "artifactDirectoriesAlloc",
            "initProtected",
            "authenticatedRange",
            "requiresAuthenticatedPages",
            "collect_plaintext",
        }
        actual = Counter(
            (path.relative_to(source).as_posix(), function, operation)
            for path in paths
            if not path.name.endswith("_test.zig")
            for function, operation in operations(path.read_text(), methods)
        )
        repository = "api/native_query_repository.zig"
        adapter = "serverless/artifacts/object_store.zig"
        expected = Counter(
            [
                ("api/lake_index_store.zig", "openProvider", "collect_plaintext"),
                (
                    "api/lake_index_store.zig",
                    "openPinned",
                    "requiresAuthenticatedPages",
                ),
                (repository, "linkableFilesystem", "linkableMount"),
                (repository, "linkedNamespace", "artifactDirectoriesAlloc"),
                (repository, "linkGenerationAs", "hardLink"),
                (adapter, "initWithClientOptions", "artifactDirectoriesAlloc"),
                (adapter, "getVerifiedRangeWithBudget", "requiresAuthenticatedPages"),
                (adapter, "getVerifiedRangeWithBudget", "authenticatedRange"),
            ]
        )
        self.assertEqual(
            actual, expected, f"Review filesystem access {actual - expected}"
        )

    def test_artifact_unit_and_sweep_turns_inherit_the_mounted_store(self):
        # A targeted turn runs after the readiness transaction closes. It must
        # keep the same enrollment and receipt path as the ordinary work page.
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        page = function_flow(db, "advanceArtifactProducerWorkPageWithAllocator")
        for document in ("document", "item.document"):
            self.assertIn(
                f"tryself.advanceArtifactProducerDocument(scratch,{document},plan.plan())",
                page,
            )
        work = function_flow(db, "advanceArtifactProducerDocument")
        self.assertIn(
            '@import("artifact_native_stream.zig").advance('
            "scratch,self.core.store,self.root_incarnation,document,plan)",
            work,
        )
        self.assertIn("tryself.advanceArtifactUnitReceiptPage(", work)

    def test_lake_sparse_scores_inherit_authenticated_private_runs(self):
        # Lake chooses an I/O context and directory. Private runs always
        # authenticate their pages, even without a table wrapping key.
        embedded = ROOT / "antfly-embedded/src"
        query = (ROOT / "antfly/src/api/lake_index_text_query.zig").read_text()
        self.assertIn(".score_spill=.{", function_flow(query, "searchSparsePart"))
        search = (embedded / "storage/db/query/search_exec.zig").read_text()
        dispatch = function_flow(search, "searchSparse")
        self.assertIn(".score_spill=executor.score_spill", dispatch)
        self.assertIn(
            "if(executor.pinned)|txn|"
            "tryentry.index.searchConstrainedAt(txn,alloc,&query,effective_k,constraints)"
            "elsetryentry.index.searchConstrained(alloc,&query,effective_k,constraints)",
            dispatch,
        )
        sparse = (embedded / "sparse/sparse.zig").read_text()
        scores = sparse.split("const ScoreAccumulator = struct", 1)[1]
        self.assertIn(
            "returnself.searchConstrainedAt(&txn,alloc,query_vec,k,constraints);",
            function_flow(sparse, "searchConstrained"),
        )
        # Both borrowed statement transactions and fresh reads use this
        # accumulator. Its private run must inherit the caller's spill policy.
        constrained = function_flow(sparse, "searchConstrainedAt")
        self.assertIn("varscore_spill=constraints.score_spill;", constrained)
        self.assertIn(".options=score_spill,", constrained)
        self.assertIn("tryspill.Sorter.init(", function_flow(scores, "add"))
        sort = (embedded / "spill_sort.zig").read_text()
        sorter = sort.split("pub const Sorter = struct", 1)[1]
        self.assertIn(".run=tryoptions.openRun(", function_flow(sorter, "init"))
        self.assertIn("returnlocation.open(", function_flow(sort, "openRun"))
        runs = (embedded / "postings_run.zig").read_text()
        self.assertIn("returnRun.createWithResources(", function_flow(runs, "open"))
        native = runs.split("const NativeRun = struct", 1)[1]
        self.assertIn(
            "trycrypto_spool.TemporaryRun.create(",
            function_flow(native, "createWithResources"),
        )
        spool = (embedded / "storage/artifact_spool.zig").read_text()
        code = "".join(t.value for t in tokens(spool))
        self.assertIn('constscratch=@import("antfly_platform").scratch;', code)
        self.assertIn("pubconstTemporaryRun=scratch.TemporaryFile(", code)

    def test_deferred_hierarchy_reads_keep_the_pinned_lake_runtime(self):
        api = ROOT / "antfly/src/api"
        query = (api / "lake_index_text_query.zig").read_text()
        # A fused result can mix archive and multiple WAL partitions with
        # identical index names. Select the member's parent before reopening.
        self.assertIn(
            "tryself.payloadBinding(index_name,public_parent)",
            function_flow(query, "planUnit"),
        )
        units = function_flow(query, "readUnits")
        acquired = units.index("tryself.payloadRuntime(binding)")
        self.assertIn(
            "plan[end].binding.declaration==binding.declaration", units[:acquired]
        )
        self.assertIn("construntime=selected.entry;", units[acquired:])
        self.assertEqual(units[acquired:].count("tryself.readUnitRun("), 2)
        active = (
            "if(self.active_recent)if(self.recent_run)|run|run.cloud_generationselse"
        )
        generation = {
            "denseIndex": active,
            "sparseIndex": active,
            "payloadRuntime": "if(run)|value|value.cloud_generationselseif(recent)",
        }
        self.assertCountEqual(
            operations(query, {"acquire"}, receiver="lake_native_runtimes"),
            [(name, "acquire") for name in generation],
        )
        for name, branch in generation.items():
            flow = function_flow(query, name)
            call = flow.partition("lake_native_runtimes.acquire(")[2].partition(";")[0]
            self.assertIn(
                f",self.store.cache_identity,self.context,{branch}"
                "self.recent_cloudelseself.cloud_generations)",
                call,
            )
        provider = function_flow(
            (api / "lake_index_store.zig").read_text(), "openProvider"
        )
        self.assertIn("hash.update(&namespace);hash.final(&cache_identity)", provider)
        cache = (api / "lake_index_native_runtime_cache.zig").read_text()
        lookup = function_flow(cache, "acquire")
        for identity in (
            "&scope",
            "&domain",
            "declaration.artifact.artifact_id",
            "binding.root.artifact_id",
            "binding.root.generation",
        ):
            self.assertIn(
                f"hash.update({identity});", lookup[: lookup.index("hash.final(")]
            )
        self.assertLess(
            lookup.index("entry.bind(context)"), lookup.index("returnentry;")
        )
        opened = function_flow(cache, "open")
        validate = opened.index(
            "if(!std.mem.eql(u8,&self.store.cache_identity,&scope))returnerror.ExternalLakeIndexStoreChanged;"
        )
        self.assertIn("tryself.store.bindGenerationMap(cloud,", opened[:validate])
        self.assertLess(validate, opened.index("self.store.artifactStore()"))
        # Vectors, HBC and sparse storage must all read through the provider.
        self.assertEqual(opened.count("=reader.storage()"), 3)
        self.assertEqual(opened.count(".read_only=true,.create_if_missing=false"), 3)

    def test_portable_cohort_export_uses_private_decoder(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        source = (db / "db.zig").read_text()
        start = source.index("    pub fn exportBackupCohortPortable(")
        export = source[start : source.index("\n    pub fn ", start + 1)]
        # Durable snapshots can outlive the exporting process. Only the
        # disposable decoder should be able to create private LSM files.
        methods = WRITERS | {"Backend", "ScratchDatabase", "createRoot"}
        self.assertEqual(
            list(operations(export, methods)),
            [
                ("exportBackupCohortPortable", "NativeStorage"),  # sealed vector reader
                ("exportBackupCohortPortable", "ScratchDatabase"),
            ],
        )

    def test_vector_sidecars_inherit_the_destination_before_sampling_or_mapping(self):
        storage = ROOT / "antfly-embedded/src/storage"
        blocks = (storage / "vector_block_store.zig").read_text()
        self.assertIn(
            "returnself.directoryScope()!=nullorself.storage.vtable.authenticated_immutable_ranges;",
            function_flow(blocks, "requiresAuthenticatedBlockReads"),
        )
        self.assertIn(
            "return!self.requiresAuthenticatedBlockReads()andself.storage.vtable.direct_immutable_mapping;",
            function_flow(blocks, "canMapPlaintextBlocks"),
        )
        self.assertIn(
            "if(owner.store.requiresAuthenticatedBlockReads())returnfalse;",
            function_flow(blocks, "canBorrowBlock"),
        )
        for operation, access in (
            ("cacheCheckpoint", "writeMetadata("),
            ("cacheValidatedGeneration", "writeMetadata("),
            ("openColdMappedBlocks", "store.storage.mapFreshImmutableArtifact("),
        ):
            flow = function_flow(blocks, operation)
            self.assertLess(
                flow.index("!store.canMapPlaintextBlocks())return"), flow.index(access)
            )
        payload = (storage / "vector_payload_store.zig").read_text()
        self.assertIn(
            "if(input.store.canMapPlaintextBlocks())native.CheckpointSharing.init(",
            function_flow(payload, "checkpointSnapshotLocked"),
        )

    def test_exact_vector_readers_follow_the_resolved_storage_owner(self):
        storage = ROOT / "antfly-embedded/src/storage"
        blocks = (storage / "vector_block_store.zig").read_text()
        # Borrowed payloads can outlive a point read in both of these paths.
        self.assertCountEqual(
            operations(blocks, {"canBorrowBlock"}),
            [
                ("locatePayload", "canBorrowBlock"),
                ("exactMappedEnabled", "canBorrowBlock"),
            ],
        )
        # Query and collection code must use the owner-aware buffer or
        # bounded positional reads. Only these fixtures inspect raw views.
        raw = {"getRawHashed", "getHashed", "viewExact", "resolveReference"}
        for name in ("db/catalog/index_manager.zig", "vector_payload_store.zig"):
            with self.subTest(path=name):
                calls = operations((storage / name).read_text(), raw)
                self.assertEqual(
                    [
                        (fn, method)
                        for fn, method in calls
                        if fn not in {"testAnnReferenceLeases", "measureLiveSharing"}
                    ],
                    [],
                )

    def test_vector_spools_use_authenticated_io(self):
        vector = ROOT.parent / "lib/vectorindex/src"
        methods = WRITERS | {"openFile", "openFileAbsolute", "readFileAlloc"}
        paths = [vector / "hbc_index.zig", *vector.glob("bulk*.zig")]
        self.assertIn(vector / "bulk_spool.zig", paths)
        self.assertIn(vector / "bulk_identity.zig", paths)
        for path in paths:
            with self.subTest(path=path.name):
                self.assertEqual(list(operations(path.read_text(), methods)), [])

    def test_spooled_vector_workspaces_erase_plaintext(self):
        vector = ROOT.parent / "lib/vectorindex/src"
        index = (vector / "hbc_index.zig").read_text()
        for name in ("buildSpoolLeaf", "partitionBulkSpool", "routeBulkSpool"):
            flow = function_flow(index, name)
            self.assertIn(".scratch.erasingArena(", flow)
            self.assertNotIn("ArenaAllocator.init(", flow)
        subtree = function_flow(index, "buildSpoolSubtree")
        self.assertLess(
            subtree.index("secureZero(u8,bytes);"),
            subtree.index("self.alloc.free(bytes);"),
        )

    def test_protected_segment_builders_replay_shared_scratch(self):
        storage = ROOT / "antfly-embedded/src/storage"
        text = (storage / "protected_text_segment.zig").read_text()
        builder = text[text.index("const Builder = struct") :]
        methods = OPERATOR_IO | {
            "readPositionalAll",
            "fileForTest",
            "backing",
            "file",
            "buffer",
            "key",
            "replay",
        }
        self.assertEqual(
            list(operations(builder, methods)),
            [("finishSource", "beginAtomicWrite"), ("finishSource", "replay")],
        )
        posting = (storage / "protected_posting_segment.zig").read_text()
        self.assertEqual(list(operations(posting, OPERATOR_IO)), [])

    def test_scratch_owners_check_failure_before_publication_and_cache_access(self):
        embedded = ROOT / "antfly-embedded/src"
        storage = embedded / "storage"
        lsm = (storage / "lsm_backend/scratch_storage.zig").read_text()
        writer = lsm[lsm.index("const Writer = struct") :]
        self.assertEqual(
            list(
                operations(
                    writer,
                    {
                        "createWithStateAllocator",
                        "sealForPublication",
                        "writeBlock",
                        "tail",
                        "renameAbsolute",
                        "spool",
                    },
                )
            ),
            [
                ("create", "createWithStateAllocator"),
                ("publish", "sealForPublication"),
                ("publish", "renameAbsolute"),
            ],
        )
        publish = function_flow(writer, "publish")
        self.assertLess(
            publish.index("tryentry.checkPath(owner.io,self.temp);"),
            publish.index("tryowner.host.storage().renameAbsolute("),
        )
        for method in ("size", "rename"):
            self.assertIn("tryentry.checkPath(", function_flow(lsm, method))
        self.assertIn("tryself.open(", function_flow(lsm, "syncFile"))
        opened = function_flow(lsm, "open")
        self.assertIn(".follow_symlinks=false", opened)
        self.assertIn("tryentry.validate(tryfile.stat(self.io));", opened)
        runs = (embedded / "postings_run.zig").read_text()
        native = runs[runs.index("const NativeRun = struct") :]
        self.assertEqual(
            list(operations(native, {"check"})),
            [("requireAvailable", "check"), ("compactStep", "check")],
        )

    def test_retained_vector_controls_resolve_their_own_generation(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        source = (db / "native_backup.zig").read_text()
        resolve = function_flow(source, "member")
        self.assertIn("findArtifact(self.snapshot,path)", resolve)
        self.assertIn("artifact.role!=current.role", resolve)
        self.assertIn("artifact.projection_name,current.projection_name", resolve)
        self.assertIn("self.member(current,", function_flow(source, "verifyExtent"))
        for verifier, selector, members in (
            ("verifyVector", "manifest.segments", 1),
            ("verifyPosting", "checkpoint.segmentCount()", 2),
        ):
            with self.subTest(verifier=verifier):
                body = function_flow(source, verifier)
                inventory = body[: body.index("self.result.addControl(")]
                self.assertIn(selector, inventory)
                self.assertEqual(inventory.count("self.member(artifact,"), members)
                self.assertEqual(inventory.count("self.verifyExtent(artifact,"), 2)
        audit = function_flow(source, "inspectProjectionCiphers")
        self.assertEqual(audit.count("wal_audit.verifyVector("), 2)
        self.assertIn("wal_audit.verifyPosting(", audit)

    def test_repair_checkpoints_inherit_the_mounted_owner(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        opening = function_flow(
            (db / "core.zig").read_text(), "openCoreResourcesFromPrimaryStore"
        )
        self.assertIn(
            "owned_primary_store_owner.storageMount().indexes().directoryParent()",
            opening,
        )
        self.assertEqual(opening.count(".parent=repair_parent"), 2)
        manager = (db / "catalog/index_manager.zig").read_text()
        cleanup = function_flow(manager, "repairCleanupState")
        self.assertLess(
            cleanup.index("location.parent!=self.protection.directoryParent()"),
            cleanup.index("index_repair_state.loadAt("),
        )
        self.assertIn(
            "manager.repair_cleanup_checkpoint = .nativeWithIo(path, std.testing.io, manager.protection.directoryParent());",
            manager,
        )
        repair = (db / "derived/index_repair_state.zig").read_text()
        write = function_flow(repair, "writeUnlockedAt")
        seal = write.index("frame.seal(")
        for publish in (
            "sink.appendSlice(encoded)",
            "writer.interface.writeAll(encoded)",
        ):
            self.assertLess(seal, write.index(publish))
        self.assertIn(
            "decodeCheckpoint(alloc,location.parent,raw)",
            function_flow(repair, "loadUnlockedAt"),
        )
        audit = function_flow(
            (db / "native_backup.zig").read_text(), "inspectProjectionCiphers"
        )
        self.assertIn("repair_checkpoint.decodeCheckpoint(alloc,parent,raw)", audit)

    def test_private_index_runs_have_no_raw_io_fallback(self):
        embedded = ROOT / "antfly-embedded/src"
        methods = WRITERS | {"readPositionalAll", "setLength"}
        methods.update({"fileForTest", "openFile", "openFileAbsolute", "readFileAlloc"})
        methods.update({"createFilePortable", "openFilePortable"})
        # Include new operator packages by default. Storage implementations,
        # service adapters and SQL have separate I/O owners.
        owned = {
            "api",
            "bench",
            "capi",
            "chatgpt",
            "cmd",
            "common",
            "serverless",
            "sql",
            "storage",
        }
        paths = {
            p
            for p in embedded.rglob("*.zig")
            if p.relative_to(embedded).parts[0] not in owned
            and p != embedded / "test_runner.zig"
        }
        storage = embedded / "storage"
        paths.add(storage / "artifact_spool.zig")
        for root, owners in (
            (
                storage,
                {
                    "db",
                    "lite",
                    "lsm",
                    "lsm_backend",
                    "persistent_sim_fixtures",
                    "wal_sim_fixtures",
                },
            ),
            (storage / "db", {"catalog"}),
        ):
            for directory in root.iterdir():
                if directory.is_dir() and directory.name not in owners:
                    paths.update(directory.rglob("*.zig"))
        reviewed = {
            "inference/managed_embedder.zig": [
                ("testFileBackedApiKeyRotation", "writeFile")
            ]
            * 2
            + [("testBedrockCredentialTrafficBypassesModelQuota", "writeFile")],
            "inference/providers/bedrock.zig": [
                ("testConverseSignedRequest", "writeFile")
            ],
            "system_catalog/selinux_linux.zig": [("init", "readFileAlloc")],
            "storage/db/algebraic/ownership_test.zig": [("scanFile", "readFileAlloc")],
            "storage/db/relational/schema_change/rewrite_staging_test.zig": [
                ("runRewrite", "openFile")
            ],
            "storage/db/relational/rows/frozen_image.zig": [
                ("inspect", "readFileAlloc")
            ],
            "storage/db/derived/index_repair_state.zig": [
                ("loadUnlockedAt", "readFileAlloc")
            ]
            * 2
            + [
                ("writeUnlockedAt", "beginAtomicWrite"),
                ("writeUnlockedAt", "createFilePortable"),
            ],
            "storage/db/derived/index_generation_manifest.zig": [
                ("writeReadyForPhysicalFormatWithStorage", "writeFileAbsolute"),
                ("writeReadyForPhysicalFormatWithStorage", "createFilePortable"),
                ("loadWithStorage", "readFileAlloc"),
                ("readLocalManifestAlloc", "readFileAlloc"),
            ],
        }
        self.assertTrue(
            reviewed.keys() <= {p.relative_to(embedded).as_posix() for p in paths}
        )
        for path in sorted(paths):
            with self.subTest(path=path.relative_to(embedded)):
                # Zig struct fields are public. Also flag extracting the backing
                # descriptor or key from a private run for use by a helper.
                checked = methods
                if path.name == "postings_run.zig":
                    checked = methods | {"file", "key"}
                # SegmentData uses mmap as a union tag for an already
                # mapped segment. Account for each reference individually.
                expected = reviewed.get(path.relative_to(embedded).as_posix(), [])
                if path == embedded / "index.zig":
                    expected = [
                        (function, "mmap")
                        for function in (
                            "fromMapped",
                            "initReader",
                            "bytes",
                            "isMapped",
                            "madviseAccessPattern",
                            "madviseDiscardCleanPages",
                            "deinit",
                        )
                    ]
                self.assertCountEqual(operations(path.read_text(), checked), expected)

    def test_lite_index_staging_inherits_mount_protection(self):
        lite = ROOT / "antfly-embedded/src/storage/lite"
        methods = WRITERS | {
            "copyIndexValueTo",
            "mmap",
            "page_cipher",
        }
        # The index adapter must obtain the staging policy from the mount.
        # Only the staging owner can select plaintext I/O or map a descriptor.
        adapter = (lite / "index_storage.zig").read_text()
        self.assertCountEqual(
            operations(
                adapter, methods | {"inherit", "mode", "plaintext", "prepareImport"}
            ),
            [
                ("create", "inherit"),
                ("publish", "prepareImport"),
                *[("checkAtomicWriteCacheAdmission", "beginAtomicWrite")] * 2,
                ("checkAtomicWriteCacheAdmission", "writeFileAbsolute"),  # test helper
            ],
        )
        staging = (lite / "artifact_staging.zig").read_text()
        self.assertCountEqual(
            operations(staging, methods),
            [
                ("open", "createFile"),
                ("writeBlock", "writePositionalAll"),
                ("patch", "writePositionalAll"),
                ("privateArtifactFile", "createFile"),
                ("mapArtifact", "mmap"),
                ("mapSnapshot", "copyIndexValueTo"),
            ],
        )

    def test_lite_forwarding_checks_file_key_before_enqueue(self):
        source = (ROOT / "antfly-embedded/src/storage/lite/docstore.zig").read_text()
        flow = function_flow(source, "enqueueRequest")
        self.assertIn(
            "tryself.file.requireSameFileKey(&writer.file);",
            flow[: flow.index("writer.enqueueRequest(")],
        )

    def test_lite_staging_rechecks_mount_and_denies_protected_mappings(self):
        source = (
            ROOT / "antfly-embedded/src/storage/lite/artifact_staging.zig"
        ).read_text()
        self.assertIn(
            "if(mount.requiresArtifactProtection()).pendingelse.plaintext",
            function_flow(source, "inherit"),
        )
        for name, mount, use in (
            ("open", "mount", "self.materialized()"),
            ("prepareImport", "destination", "cached_start=null"),
        ):
            flow = function_flow(source, name)
            self.assertIn(
                f"if(self.protected()!={mount}.requiresArtifactProtection())returnerror.ArtifactProtectionChanged;",
                flow[: flow.index(use)],
            )
            self.assertIn(
                f"if({mount}!=self.owner)tryself.owner.requireSameFileKey({mount});",
                flow[: flow.index(use)],
            )
        mapped = function_flow(source, "map")
        self.assertIn(
            "if(self.protected())returnerror.MappedArtifactUnsupported;",
            mapped[: mapped.index("mapArtifact(")],
        )
        snapshot = function_flow(source, "mapSnapshot")
        self.assertIn(
            "if(docs.file.requiresArtifactProtection()or(trysnapshot.readFile()).requiresArtifactProtection())returnerror.MappedArtifactUnsupported;",
            snapshot[: snapshot.index("privateArtifactFile(")],
        )

    def test_preexisting_files_and_indirect_writes(self):
        source = """
        fn stage() void {
            const file = try dir.openFile(io, path, .{ .mode = .read_write });
            var out = file.writer(io, &buffer);
            const map = file.createMemoryMap;
            try dir.copyFile(io, source, dir, dest, .{});
            const memory = bytes.writer();
            try output.writer.writeAll(bytes);
        }
        """
        self.assertEqual(
            list(operations(source, OPERATOR_IO)),
            [
                ("stage", name)
                for name in ("openFile", "writer", "createMemoryMap", "copyFile")
            ],
        )

    def test_operator_examples(self):
        source = """
        // dir.writeFile()
        test "fixture" { if (true) { try dir.createFile(io); } }
        fn sort() void {
            const help = ".writeFile()";
            const open = dir.createFile;
            const reflected = @field(std.Io.Dir, "createFile");
            @field(opts, "protect_pages",) = false;
            try dir.@"createFile"(io);
            try existing.writePositionalAll(io, bytes, 0);
            const write = existing.writeStreamingAll;
            opts.protect_pages = false;
            const host = local.storage_lsm_backend.NativeStorage;
        }
        """
        self.assertEqual(
            list(operations(source)),
            [
                ("sort", "createFile"),
                ("sort", "@field:createFile"),
                ("sort", "@field:protect_pages"),
                ("sort", "createFile"),
                ("sort", "writePositionalAll"),
                ("sort", "writeStreamingAll"),
                ("sort", "protect_pages"),
                ("sort", "NativeStorage"),
            ],
        )


class ProofActivationReplayPolicy(unittest.TestCase):
    def test_all_metadata_replay_paths_retain_the_first_enrollment_decoder(self):
        # An activation-only effect need not repeat a verifier or marker.
        # Preserve the same floor even when the other proof checks are idle.
        root = ROOT / "antfly/src/metadata"
        protocol = (root / "topology_protocol.zig").read_text()
        guard = function_flow(protocol, "requireRetainedProofActivation")
        self.assertIn("if(prior.version<pq_store_root_version)return;", guard)
        store = (root / "storage/apply_store.zig").read_text()
        effect = function_flow(store, "applyHotStandbyChunk")
        self.assertLess(
            effect.index(
                "topology_protocol.requireRetainedProofActivation("
                "self.alloc,trystagingGet(&txn,row.key),row.value)"
            ),
            effect.index("trytxn.put(row.key,value)"),
        )
        for backend in ("installSnapshotFromRaft", "installQuePaxaSnapshot"):
            with self.subTest(backend=backend):
                self.assertIn(
                    "self.installMetadataSnapshot(", function_flow(store, backend)
                )
        install = function_flow(store, "installMetadataSnapshot")
        self.assertLess(
            install.index(
                "trycheckSnapshotEnrollmentRows(alloc,group_id,existing,rows)"
            ),
            install.index("trytxn.put(row.key,row.value)"),
        )
        self.assertIn(
            "topology_protocol.requireRetainedProofActivation("
            "alloc,before_activation,after_activation)",
            function_flow(store, "checkSnapshotEnrollmentRows"),
        )


# Check every storage consumer. An index implementation can be moved to a
# new package without going through an index manager. Opening an existing
# file for replacement, handing out a writer and retaining an inode all
# require the same review as creating the original file.
FILE_ACQUISITION = {
    # Track public file publishers independently of their low-level writer.
    # Remote reads that materialize a local file have the same requirements.
    "capiRenameFilePath",
    "copyDirectoryFromLocation",
    "copyDirectoryFromLocationUsingIo",
    "copyDirectoryFromLocationUsingIoWithCancellation",
    "copyDirectoryRecursive",
    "copyDirectoryRecursiveUsingIo",
    "copyDirectoryToLocation",
    "copyDirectoryToLocationUsingIoWithCancellation",
    "copyDirectoryToLocationWithCancellation",
    "copyFileAbsoluteWithIoOptions",
    "copyFileAbsoluteWithIoOptionsCancellable",
    "copyFileDurableCancellableWithSink",
    "copyFileFromLocation",
    "copyFileFromLocationUsingIo",
    "copyFileFromLocationUsingIoWithCancellation",
    "copyFileToLocation",
    "copyFileToLocationUsingIoWithCancellation",
    "copyFileToLocationWithCancellation",
    "copyFileVerified",
    "copyVerifiedManifest",
    "retainPinnedNativeManifest",
    "createUploadStage",
    "downloadDirectoryRecursive",
    "downloadDirectoryRecursiveWithCancellation",
    "downloadDirectoryRecursiveWithPageSize",
    "downloadDirectoryRecursiveWithPageSizeAndCancellation",
    "getFile",
    "getFileVersionWithIo",
    "getFileWithIo",
    "getPrefixWithControl",
    "getPrefixWithIo",
    "publishDownload",
    "reopenStagingFile",
    "replaceFileDurable",
    "stageDownload",
    "writeAtomic",
    "writeFileAtomicallyWithCancellation",
    "writeFileDurable",
    "publishFile",
    "readFileWithCancellation",
    "writeAtomicMember",
    "writeControlWithCancellation",
    "writeRetention",
    # These helpers can create a file even when the caller has no Dir.
    "createPrivate",
    "writeFileAbsoluteIfAbsent",
    "writeFileAbsoluteIfAbsentWithIo",
    "writeFileAbsoluteIfAbsentWithIoAndCancellation",
    "writeFileToLocation",
    "copyFileAndHashCancellable",
    "copyFileFromLocationVerifiedUsingIo",
    "copyDirectoryRecursiveUsingIoWithCancellation",
    "copyNativeDirectoryWithIntegrityUsingIo",
    "copyDirectoryRecursiveWithIo",
    "writeControlFile",
    "copyPlainArchive",
    "atomicFile",
    "openFile",
    "openFileAbsolute",
    "openFilePortable",
    "createFile",
    "createFileAbsolute",
    "createFileAtomic",
    "createFilePortable",
    "createFileAtomicPortable",
    "createMemoryMap",
    "createAtomicWriteFdPosix",
    "writeFile",
    "writeFileAbsolute",
    "writeFileAtomic",
    "writeFileAtomically",
    "writeFileAtomicallyDurable",
    "makeTempFile",
    "tmpfile",
    "mkstemp",
    "renameAbsolute",
    "hardLink",
    "symLink",
    "linkat",
    "symlinkat",
    "renameat",
    "renameat2",
    "renamePreserve",
    "renameFilePortable",
    "openat",
    "openat2",
    "creat",
    "fopen",
    "fdopen",
    "fwrite",
    "mmap",
    "pwrite",
    "pwritev",
    "writev",
    "ftruncate",
    "setLength",
    "CreateFileW",
    "NtCreateFile",
    "CreateFileMappingW",
}


def storage_sources(pkg):
    """Scan first-party runtime code in either flat or src-based packages."""
    root = pkg.parent
    # Build drivers and standalone executables never run in the database.
    omitted = {
        ("bench",),
        ("build_support",),
        ("tools",),
        ("pkg", "grepaf"),
        ("pkg", "inference"),
        ("pkg", "inference-client"),
    }
    for path in first_party_sources(root, omitted):
        parts = path.relative_to(root).parts
        if len(parts) == 1 and path.name in {
            "build.zig",
            "build.focused.zig",
            "embedded.build.zig",
            "bench_execution_boundaries.zig",
            "build_memory_profile_test.zig",
            "build_read_session_graph_test.zig",
            "build_test_filters.zig",
        }:
            continue
        if len(parts) >= 3 and parts[0] in {"lib", "pkg"}:
            if parts[2] in {
                "tools",
                "build",
                "bench",
                "benchmarks",
                "examples",
                "scripts",
                "tests",
                "test",
            }:
                continue
            if len(parts) == 3 and path.name in {"build.zig", "build_support.zig"}:
                continue
        yield path


def storage_io_sites(pkg):
    checked = ARTIFACT_IO | WRITERS | FILE_ACQUISITION
    for path in storage_sources(pkg):
        # The shared libraries also have stdout and trace writers. Track
        # acquisitions and concrete file methods there, as well as generic
        # writer references in every database package and new runtime.
        parts = path.relative_to(pkg.parent).parts
        relative = path.relative_to(
            pkg if parts[0] == pkg.name else pkg.parent
        ).as_posix()
        methods = checked | {"rename"}
        if parts[0] != "lib":
            methods = methods | {"writer"}
        source = PolicySource(path.read_text())
        for function, method in operations(
            source, methods, bare=FILE_ACQUISITION, file_renames=True
        ):
            yield relative, function, method
        # The shared private-file adapters can allocate or retain a file
        # without a raw open in the caller. Count the acquisition even
        # when a different helper streams the bytes into that file.
        for function, ts, _, i in module_references(
            source,
            "snapshot_files",
            {"snapshot_files"},
            {"create", "createFile", "retain", "replaceControl"},
        ):
            yield relative, function, "snapshot_files." + ts[i].value
        for function, ts, _, i in module_references(
            source, "seed_files", {"seed_files"}, {"atomic", "copy"}
        ):
            yield relative, function, "seed_files." + ts[i].value
        if "Publication" in source.text:
            for function, ts, _, i in module_references(
                source, None, {"Publication"}, {"stage", "writeIfAbsent", "commit"}
            ):
                yield relative, function, "Publication." + ts[i].value
        # Native open and write also have common non-file names. Follow
        # namespace aliases without treating every HTTP writer as libc.
        if any(
            name in source.text
            for name in (
                ".c.",
                ".c;",
                "posix",
                "linux",
                "windows",
                "@cImport",
                "libc",
                "@field(",
            )
        ):
            for function, ts, _, i in module_references(
                source,
                None,
                {"c", "C", "libc", "posix", "linux", "windows", "system"},
                {
                    "open",
                    "openZ",
                    "openW",
                    "openatZ",
                    "openatW",
                    "write",
                    "link",
                    "rename",
                    "truncate",
                },
            ):
                yield relative, function, "native." + ts[i].value


class DatabaseFilePolicy(unittest.TestCase):
    def test_artifact_guard_distinguishes_capability_checks_and_callback_use(self):
        source = """
            const direct = storage.mapDirectImmutableArtifact;
            fn rebuild() !void {
                if (files.vtable.open_leased_immutable_source != null)
                    _ = try files.openLeasedImmutableSource(a, path);
                if (files.vtable.map_immutable_artifact == null) return;
                if (files.vtable.map_immutable_artifact) |map| _ = map;
                const write = files.vtable.write_file_absolute;
                _ = @field(files.vtable, "begin_atomic_write");
                _ = files.vtable.append_file_absolute.?;
                _ = files.@"mapFreshImmutableArtifact";
                _ = index.privateScratchDirectory(root);
                _ = index.authenticatedScratchDirectory(root);
                _ = writer.finishMapped;
                _ = "files.mapImmutableArtifact";
            }
            test "fixture" { _ = files.mapValidatedImmutableArtifact; }
        """
        self.assertEqual(
            list(operations(source, ARTIFACT_IO)),
            [
                (None, "mapDirectImmutableArtifact"),
                ("rebuild", "openLeasedImmutableSource"),
                ("rebuild", "map_immutable_artifact"),
                ("rebuild", "write_file_absolute"),
                ("rebuild", "@field:begin_atomic_write"),
                ("rebuild", "append_file_absolute"),
                ("rebuild", "mapFreshImmutableArtifact"),
                ("rebuild", "privateScratchDirectory"),
                ("rebuild", "authenticatedScratchDirectory"),
                ("rebuild", "finishMapped"),
            ],
        )

    def test_merge_windows_follow_the_authenticated_run_reader(self):
        lsm = ROOT / "antfly-embedded/src/storage/lsm_backend"
        compaction = (lsm / "compaction.zig").read_text()
        self.assertIn(
            "mergeRunWindow(BackendType,backend,run_reads.storage(backend).?,",
            function_flow(
                compaction, "makePersistedRunsFromSelectedRunsWithForegroundPolicy"
            ),
        )
        merge = function_flow(compaction, "mergeRunWindow")
        for init in ("init", "initSeries"):
            self.assertIn(f"PersistedRunCursor.{init}(allocator,input_storage,", merge)
        pending = compaction.split("pub const PendingTombstoneReconcile = struct", 1)[1]
        self.assertIn(
            "RunIndexReader.open(run_reads.storage(backend).?,",
            function_flow(pending, "step"),
        )
        cursor = compaction.split("const PersistedRunCursor = struct", 1)[1]
        self.assertIn(
            ".reader=tryinput.takeDataReader()", function_flow(cursor, "initFromFooter")
        )
        read = function_flow(cursor, "ensureCurrentWindow")
        self.assertIn("tryself.read_window.read(&self.reader,", read)
        self.assertIn("borrowedorelsetryself.reader.readRangeAlloc(", read)
        # Only memory pressure may fall back to the original per-block read.
        window = function_flow((lsm / "merge_read_window.zig").read_text(), "read")
        self.assertIn("reader.readRangeInto(", window)
        self.assertIn("else=>returnerr,", window)
        runs = (lsm / "run_reads.zig").read_text()
        self.assertIn(
            ".open_pinned_windowed_file=coldReader", function_flow(runs, "storage")
        )
        self.assertIn(".read_range_into=Pin.read,", function_flow(runs, "coldReader"))
        self.assertIn(
            "returnfrom(ptr).file.readInto(offset,out);", function_flow(runs, "read")
        )

    def test_guard_follows_storage_adapters_and_durable_copy_helpers(self):
        source = """
            fn rebuild() error{Busy}!void {
                const helper = struct {
                    fn copy() void {
                        _ = @field(paths, "copyFileDurablePortable");
                        _ = paths.copyDirectoryDurablePortable;
                    }
                };
                const write = storage.beginAtomicWrite;
                _ = storage.beginAtomicWriteWithPermit;
                try storage.appendFileAbsolute(a, dest, data, true);
                try storage.appendFileAbsoluteChecked(a, dest, data, true, &maybe);
            }
            const create = paths.createFilePortable;
            test "fixture" { _ = storage.beginAtomicWrite; }
        """
        self.assertEqual(
            list(operations(source)),
            [
                ("copy", "@field:copyFileDurablePortable"),
                ("copy", "copyDirectoryDurablePortable"),
                ("rebuild", "beginAtomicWrite"),
                ("rebuild", "beginAtomicWriteWithPermit"),
                ("rebuild", "appendFileAbsolute"),
                ("rebuild", "appendFileAbsoluteChecked"),
                (None, "createFilePortable"),
            ],
        )

    def test_encrypted_indexes_route_before_opening_raw_sinks(self):
        storage = ROOT / "antfly-embedded/src/storage"
        text = (storage / "persistent.zig").read_text()
        reopen = function_flow(text, "openPublishedSource")
        authenticate = reopen.index(
            "if(self.protection)|*scope|return.fromNative(tryprotected_text.open("
            "self.allocator,self.storage,path,scope,seg_id))"
        )
        for method in ("openLeasedImmutableSource", "mapImmutableArtifact"):
            self.assertLess(
                authenticate, reopen.index("tryself.storage." + method + "(")
            )
        native = function_flow(text, "mapFile")
        self.assertLess(
            native.index(
                "if(self.protection!=null)returnerror.LsmProtectionModeMismatch;"
            ),
            native.index("mapSegmentFile(path)"),
        )
        for name, direct in (("publishImpl", "publish"), ("beginWrite", "begin")):
            write = function_flow(text, name)
            self.assertIn("if(self.protection)|*scope|return", write)
            self.assertLess(
                write.index("protected_text." + direct + "("),
                write.index(".beginAtomicWrite("),
            )
        forwarding = function_flow(text, "prepareMergedSegmentToFileWithSourceMap")
        self.assertIn("self.prepareMergedSegmentToFileWithOptions(", forwarding)
        for name, segment_id in (
            ("indexSegmentFromSinkBuilder", "seg_id"),
            ("prepareMergedSegmentToFileWithOptions", "new_seg_id"),
        ):
            write = function_flow(text, name)
            self.assertIn(
                "if(store.protection!=null)nullelseif(store.storage_owner)", write
            )
            self.assertIn("elsetrystore.beginWrite(", write)
            self.assertIn(f"elsetrystore.openPublishedSource(path,{segment_id})", write)

        graph = (storage / "leann_store.zig").read_text()
        publish = function_flow(graph, "writePublication")
        self.assertIn(
            "if(self.graph_protection!=null){varsink=tryself.stageProtectedPublication();returnsink.finish();}",
            publish,
        )
        sealed = function_flow(graph, "stageProtectedPublication")
        self.assertIn("encoder.init(&sink,scope,", sealed)
        self.assertLess(
            sealed.index("self.writeEncoded(&stream.writer)"),
            sealed.index("tryencoder.finish()"),
        )

        for file, function, scope, protected in (
            (
                "vector_block_store",
                "appendWriter",
                "directory_owner",
                "protected_wal.append",
            ),
            (
                "posting_segment_store",
                "appendBatchWithOptions",
                "wal_protection",
                "frames.appendScoped",
            ),
        ):
            write = function_flow((storage / (file + ".zig")).read_text(), function)
            self.assertIn(f"if(self.{scope})|*scope|{protected}(", write)
            self.assertIn("elseself.storage.appendFileAbsoluteChecked(", write)
        posting = function_flow(
            (storage / "posting_segment_store.zig").read_text(),
            "beginStagedCheckpointSegment",
        )
        self.assertIn("if(self.protection)|*scope|tryprotected.begin(", posting)
        self.assertIn("elsetryself.storage.beginAtomicWrite(", posting)

        vectors = (
            (storage / "vector_block_store.zig")
            .read_text()
            .split("const BuildSpools = struct", 1)[1]
        )
        create = function_flow(vectors, "init")
        self.assertIn(
            "if(store.directoryScope()!=nullorstore.protected_scratch)", create
        )
        self.assertIn("if(store.directoryScope())|owner|owner.io", create)
        self.assertIn("tryio.randomSecure(&secret);", create)
        self.assertIn("scope=.initForDirectory(io,&secret,build_id)", create)
        self.assertIn("returnprotected_wal.readSpool(", function_flow(vectors, "read"))
        flush = function_flow(vectors, "flush")
        self.assertLess(
            flush.index("if(self.scope)|*scope|"),
            flush.index("tryprotected_wal.append("),
        )
        self.assertIn("}elsetryself.store.storage.appendFileAbsolute(", flush)

    def test_vector_builds_keep_scratch_policy_without_a_directory_key(self):
        storage = ROOT / "antfly-embedded/src/storage"
        policy = function_flow((storage / "db/protection.zig").read_text(), "vectors")
        self.assertIn(".directory=self.directoryParent()", policy)
        self.assertIn(".protected_scratch=self.protectScratch()", policy)
        blocks = (storage / "vector_block_store.zig").read_text()
        self.assertIn(
            ".protected_scratch=binding.protected_scratch",
            function_flow(blocks, "openInternalWithState"),
        )
        refresh = function_flow(blocks, "openWithBlocksReusing")
        # A refresh reuses one mount. Role and protection cannot be mixed
        # with storage and roots selected by a different caller.
        self.assertIn(
            "openReaders(alloc,previous.store.storage,previous.store.root_dir,"
            "previous.store.protection(),previous.store.read_only,previous)",
            refresh,
        )
        self.assertNotIn("storage:lsm_backend.Storage", refresh)
        self.assertNotIn("root_dir:[]constu8", refresh)
        self.assertIn(
            ".protected_scratch=self.protected_scratch",
            function_flow(blocks, "protection"),
        )
        self.assertIn(
            ".protected_scratch=self.protected_scratch",
            function_flow(blocks, "prepareStagedGenerationMode"),
        )
        db = (storage / "db/db.zig").read_text()
        self.assertIn(
            "source_policy.protection=protection.vectors();",
            function_flow(db, "openSourceVectorsObserved"),
        )
        source = function_flow(
            (storage / "vector_payload_store.zig").read_text(), "openWithPolicy"
        )
        self.assertIn("varbinding=policy.protection;", source)
        self.assertIn("native.Store.openReaders(", source)
        self.assertEqual(
            source.count("native.Store.openReaders(alloc,storage,root,binding,"),
            source.count("native.Store.openReaders("),
        )

    def test_borrowed_metadata_checkpoints_follow_the_physical_mount(self):
        storage = ROOT / "antfly-embedded/src/storage"
        erased = (storage / "backend_erased.zig").read_text()
        self.assertIn(
            ".artifact_protection=if(Handle==Store)handle.artifact_protectionelse.unclassified,",
            function_flow(erased, "storeFrom"),
        )
        self.assertIn(
            "returnself==.plaintextordestination==.protected;",
            function_flow(erased, "canCopyTo"),
        )

        # The C owner passes its mounted store through. A borrowed catalog has
        # no ApplyStore keyring, even when the underlying Lite file is keyed.
        owner = (ROOT / "antfly/src/capi/server_owner.zig").read_text()
        self.assertIn(
            ".borrowed_store=if(system_store)|system|system.storeelsenull,",
            function_flow(owner, "openMetadataApplyStore"),
        )
        metadata = (ROOT / "antfly/src/metadata/storage/apply_store.zig").read_text()
        raw = function_flow(metadata, "writeHotStandbyCheckpointTxn")
        copy = function_flow(metadata, "copyHotStandbyCheckpoint")
        denial = "returnerror.ManagedApplySnapshotProtectionRequired;"
        self.assertLess(
            raw.index(
                "if(!self.store.runtime_store.artifact_protection.canCopyTo(.plaintext))"
                + denial
            ),
            raw.index(".createFile("),
        )
        self.assertLess(
            copy.index(
                "if(!donor.store.runtime_store.artifact_protection.canCopyTo("
                "self.store.runtime_store.artifact_protection))" + denial
            ),
            copy.index("tryself.importCheckpointRows("),
        )

    def test_checkpoint_staging_binds_source_destination_and_scratch(self):
        storage = ROOT / "antfly/src/data/storage"
        donor = (storage / "managed_checkpoint_donor.zig").read_text()
        save = function_flow(donor, "save")
        before_copy = save.index("trystream(")
        self.assertLess(save.index("tryslot.authenticate("), before_copy)
        self.assertLess(save.index("tryrecord.seal("), before_copy)
        for name in ("Projection", "Primary"):
            self.assertIn(f".binding=tryauthority.cohort{name}Identity(seal.cut,", save)
        stream = function_flow(donor, "stream")
        self.assertLess(
            stream.index("Opener.initScoped("),
            stream.index("while(tryopener.nextFrame())"),
        )
        self.assertLess(
            stream.index("while(tryopener.nextFrame())"),
            stream.index("private.create("),
        )
        self.assertIn("file.writePositionalAll(io,bytes,offset)", stream)
        self.assertIn("expected.sha256", stream)

        converted = function_flow(
            (storage / "managed_checkpoint_conversion.zig").read_text(),
            "convertPrimary",
        )
        self.assertIn("authority.cohortPrimaryIdentity(binding.source.cut,", converted)
        self.assertIn("authority.cohortPrimaryIdentity(binding.next,", converted)
        self.assertLess(
            converted.index("Opener.initScoped("), converted.index(".createFile(")
        )
        self.assertIn("Sealer.initScoped(a,io,authority.provider,next,", converted)
        self.assertLess(
            converted.index("trysealer.interface.writeAll(frame)"),
            converted.index("trysealer.finish()"),
        )

        # A partial relay is never an installation receipt. Authenticate the
        # manifest before opening staging and recheck both files on completion.
        transfer = (storage / "managed_checkpoint_transfer.zig").read_text()
        receiver = transfer.split("pub const Receiver = struct", 1)[1]
        opened = function_flow(receiver, "open")
        self.assertLess(
            opened.index("trybinding.authenticate("), opened.index("private.create(")
        )
        # Even an interrupted receive may leave a durable prefix. Only the
        # enrolled donor can authorize bytes for this recipient and offset.
        accept = function_flow(receiver, "accept")
        write = accept.index("tryfile.writePositionalAll(")
        self.assertIn(
            "tryenrollment.message(self.binding,request,chunk.bytes)", accept[:write]
        )
        self.assertIn(
            "trychunk.proof.verifyEnrolled(.raft_checkpoint_relay_frame,"
            "enrollment.donor.classical_key,enrollment.verifier,digest)",
            accept[:write],
        )
        self.assertLess(
            accept.index("tryfile.sync("), accept.index("self.offsets[i]+=")
        )
        finished = function_flow(receiver, "finish")
        self.assertIn("self.next()!=null", finished)
        self.assertIn(
            "tryverify(self.io,self.files[i],descriptor(&self.manifest,part),context)",
            finished,
        )
        self.assertLess(
            finished.index("tryunchanged(stamp,named)"),
            finished.index(".sealed_manifest=self.sealed"),
        )

    def test_storage_audit_reuses_only_the_current_file_and_preserves_literals(self):
        from unittest.mock import patch

        source = """
            const snap = @import("snapshot_files.zig");
            const seed = @import("seed_files.zig");
            fn freeze() !void {
                try @field(dir, "createFile")(io, path, .{});
                try @field(snap, "retain")(src, dst);
                try @field(seed, "atomic")(io, path, data);
                try Publication.commit(state);
                try std.posix.write(fd, data);
            }
        """
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "pkg"
            path = "future/shard.zig"
            file = root / path
            file.parent.mkdir(parents=True)
            file.write_text(source)
            with patch(__name__ + ".tokens", wraps=tokens) as tokenize:
                self.assertCountEqual(
                    storage_io_sites(root),
                    [
                        (path, "freeze", name)
                        for name in (
                            "@field:createFile",
                            "snapshot_files.retain",
                            "seed_files.atomic",
                            "Publication.commit",
                            "native.write",
                        )
                    ],
                )
                tokenize.assert_called_once_with(source)
                file.write_text(
                    "fn next() !void { try dir.createFile(io, path, .{}); }"
                )
                self.assertEqual(
                    [(path, "next", "createFile")], list(storage_io_sites(root))
                )
                self.assertEqual(tokenize.call_count, 2)

        # Reversing the inspection order must leave the raw selectors intact.
        syntax = PolicySource(source)
        normalized, _ = syntax.selectors
        self.assertNotIn("@field", [token.value for token in normalized])
        self.assertEqual([("freeze", "@field:createFile")], list(operations(syntax)))

    def test_new_query_and_adapter_packages_cannot_create_files_implicitly(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "pkg"
            expected = Counter()
            for path in (
                "antfly-embedded/src/sql/future/window.zig",
                "antfly-embedded/src/vector/new_index.zig",
                "antfly/src/api/new_backend/cache.zig",
                "antfly/src/serverless/future/export.zig",
                "antfly-client/src/stream/import.zig",
                "antfly-server-api/src/derived/scratch.zig",
                "new-storage-backend/src/durable/table.zig",
                "lib/new-index/src/retained/keys.zig",
                "lib/new-index/flat.zig",
                "new-package/engine.zig",
                "new_backend/retained.zig",
                "builder.zig",
            ):
                top_level = (
                    path.startswith(("lib/", "new_backend/")) or path == "builder.zig"
                )
                dest = (root.parent if top_level else root) / path
                dest.parent.mkdir(parents=True, exist_ok=True)
                dest.write_text(
                    """
                    const native = std.c;
                    const owner = native;
                    const create = std.Io.Dir.createFile;
                    const files = backup.Publication;
                    fn stage() !void {
                        _ = files.stage;
                        _ = files.writeIfAbsent;
                        _ = try files.createPrivate(io, dir, name, .{});
                        _ = try backup.copyPlainArchive(a, io, path, dest, pin, report);
                        try dir.rename("stage", dir, "installed", io);
                        const publish = io_api.Dir.rename;
                        _ = rename(old_path, new_path);
                        const operation = .{ .rename = .rename };
                        const borrowed = @field(dir, "openFile");
                        const out = try dir.createFileAtomic(io, name, options);
                        try out.file.writeStreamingAll(io, bytes);
                        try out.file.setLength(io, length);
                        _ = owner.open;
                        _ = @field(owner, "write");
                        _ = try openat(fd, name, flags, perm);
                    }
                    test "example" { _ = dir.createFile; }
                    """
                )
                expected[path, None, "createFile"] += 1
                for method in (
                    "Publication.stage",
                    "Publication.writeIfAbsent",
                    "createPrivate",
                    "copyPlainArchive",
                    "rename",
                    "rename",
                    "rename",
                    "@field:openFile",
                    "createFileAtomic",
                    "writeStreamingAll",
                    "setLength",
                    "native.open",
                    "native.write",
                    "openat",
                ):
                    expected[path, "stage", method] += 1
            self.assertEqual(Counter(storage_io_sites(root)), expected)

    def test_serverless_plaintext_directories_remain_disposable_fixtures(self):
        serverless = ROOT / "antfly/src/serverless"
        fixture = (serverless / "fixture_directory.zig").read_text()
        test = function_flow(fixture, "forTest")
        self.assertLess(
            test.index('if(!@import("builtin").is_test)@compileError('),
            test.index("returncreate("),
        )
        benchmark = function_flow(fixture, "forPublicationBenchmark")
        self.assertIn("tmp:*conststd.testing.TmpDir", benchmark)
        self.assertIn("enum{manifests,wal}", benchmark)
        self.assertIn('".zig-cache/tmp/{s}/publication/{s}"', benchmark)
        methods = {"forPublicationBenchmark"}
        actual = []
        for path in storage_sources(ROOT):
            source = path.read_text()
            if "forPublicationBenchmark" not in source:
                continue
            actual.extend(
                (path, name)
                for name, member in operations(source, methods, bare=methods)
                if member == "forPublicationBenchmark"
            )
        baseline = serverless / "build/document_facts_publication_bench.zig"
        self.assertCountEqual(actual, [(baseline, "run")] * 2)
        for relative in (
            "catalog/fs_store.zig",
            "catalog/fs_progress_store.zig",
            "manifest/fs_store.zig",
            "wal/fs_store.zig",
        ):
            store = (serverless / relative).read_text()
            self.assertIn("directory: FixtureDirectory,", store)
            self.assertIn(
                ".directory=tryFixtureDirectory.forTest(alloc,root_dir)",
                function_flow(store, "init"),
            )

    def test_rebuild_cursor_inspection_cannot_acquire_write_authority(self):
        db = ROOT / "antfly-embedded/src/storage/db"
        state = (
            (db / "backfill_state.zig")
            .read_text()
            .split("pub const RebuildState = struct", 1)[1]
        )
        self.assertIn(
            "}=.inspection,",
            "".join(token.value for token in tokens(state.split("pub fn", 1)[0])),
        )
        self.assertIn(
            "if(self.protection==.inspection)returnerror.RebuildStateOwnerRequired;",
            function_flow(state, "requireWriter"),
        )
        self.assertIn(
            "if(state.protection==.inspection)state.protection=.plaintext;",
            function_flow(state, "forPlaintext"),
        )
        self.assertIn("owner:*constProtection,", function_flow(state, "withProtection"))
        self.assertIn(
            "if(frame.isAesVersion(frame.version(encoded)))returnif(self.protection==.inspection).legacyelse.corrupt;",
            function_flow(state, "decode"),
        )
        self.assertIn(
            "if(self.protection!=.inspection)tryself.restartWithIo(io);",
            function_flow(state, "checkWithIo"),
        )
        for name in (
            "updateWithIo",
            "clearWithIo",
            "removeLegacyAfterMigrationWithIo",
            "publishEncodedWithIo",
        ):
            body = function_flow(state, name).split("!void{", 1)[1]
            body = body.removeprefix("if(builtin.os.tag==.freestanding)return;")
            self.assertTrue(body.startswith("tryself.requireWriter();"), name)
        binding = function_flow((db / "protection.zig").read_text(), "bindRebuild")
        self.assertIn(
            ".directory=>|mount|state.withProtection(mount,name,@tagName(kind)),",
            binding,
        )
        self.assertIn(".plaintext,.scratch_only=>state.forPlaintext(),", binding)

    def test_graph_detached_projection_accepts_only_a_bound_rebuild_cursor(self):
        graph = (ROOT / "antfly-embedded/src/graph/graph.zig").read_text()
        opening = function_flow(graph, "openCatalogProjection")
        self.assertLess(
            opening.index(
                'state.requireIndexOwner(opts.directory_parent,index_name,"graph")'
            ),
            opening.index("tryopenEdgeStore("),
        )
        batch = function_flow(graph, "rebuildReverseFromOwnedOutgoingEdgesResumeWithIo")
        self.assertNotIn("RebuildState.init", batch)
        self.assertNotIn("withProtection(", batch)
        self.assertIn("if(self.rebuild_state)|state|trystate.updateWithIo(", batch)
        self.assertIn("if(self.rebuild_state)|state|trystate.clearWithIo(", batch)

    def test_retained_certificates_inherit_the_mount_during_copy_and_recovery(self):
        root = ROOT / "antfly/src/serverless/artifacts"
        store = (root / "fs_store.zig").read_text()
        self.assertNotIn("pub fn writeMember(", store)
        put = function_flow(store, "putInScope")
        self.assertEqual(put.count(".mounted=.{.store=self,.id=artifact_id}"), 2)
        writer = function_flow(store, "writeRetention")
        self.assertIn("constid=tryrecord.name(&buf)", writer)
        self.assertIn(".mounted=.{.store=self,.id=id}", writer)
        publication = function_flow(store, "publishFile")
        self.assertIn(".permissions=.fromMode(0o600)", publication)
        self.assertIn("trybinding.store.mount.?.write(", publication)
        records = (root / "retained_closure.zig").read_text()
        reader = function_flow(records, "read")
        self.assertIn("trymount.readAt(", reader)
        self.assertIn("tryself.checkSize(bytes.len)", reader)
        for name in ("invalidate", "remember"):
            self.assertIn("tryfs.writeRetention(", function_flow(records, name))
        audit = (root / "root_audit.zig").read_text()
        self.assertIn(
            "tryRetention.fromInventory(relative)", function_flow(audit, "spoolBinding")
        )
        payload = function_flow(audit, "spoolPayload")
        self.assertIn("tryfs.mount.?.reader(file,io,binding.id,", payload)
        self.assertIn("tryrecord.checkSize(reader.length)", payload)
        member = function_flow((root / "root_copy.zig").read_text(), "member")
        self.assertIn("tryaudit.spoolBinding(", member)
        self.assertIn("copyFrom(a,io,binding.id,spool.source.mount,", member)

    def test_offline_and_fixture_control_writes_require_explicit_owners(self):
        root = ROOT / "antfly/src"
        control = (root / "common/migration_files.zig").read_text()
        body = function_flow(control, "writeAtomic")
        self.assertIn("control:Control", body)
        self.assertIn("trysnapshot_files.replaceControl(io,parent,", body)
        self.assertNotIn("createFilePortable(", body)
        for path, role in (
            ("standalone/offline_catalog.zig", "released_catalog"),
            ("storage/vector_migration_offline.zig", "vector_maintenance"),
        ):
            source = "".join(token.value for token in tokens((root / path).read_text()))
            self.assertEqual(source.count("files.writeAtomic("), 1)
            self.assertIn(".{" + "." + role + "=encoded}", source)
        copy = function_flow(
            (root / "storage/vector_migration_offline.zig").read_text(), "copyChunk"
        )
        payload = copy.index("output.writePositionalAll(")
        for ownership in (
            "snapshot_files.Published.openFile(",
            "snapshot_files.create(io,.cwd(),to,.preserve)",
            "(tryoutput.stat(io)).size<progress.offset",
        ):
            self.assertLess(copy.index(ownership), payload)
        cursor = copy.index("trysave(alloc,io,cursor_path,progress.*)")
        for pin in ("input", "staged"):
            check = copy.index(f"try{pin}.requireCurrent(io,.cwd())")
            self.assertLess(payload, check)
            self.assertLess(check, cursor)
        store = (root / "serverless/artifacts/fs_store.zig").read_text()
        fixture = function_flow(store, "writeFileAtomicallyWithCancellation")
        self.assertLess(
            fixture.index('if(!@import("builtin").is_test)@compileError('),
            fixture.index("returnwriteControlWithCancellation("),
        )

    def test_checkpoint_lifetime_requires_a_storage_lease_before_flushing(self):
        root = ROOT / "antfly-embedded/src/storage"
        io = (root / "lsm_backend/storage_io.zig").read_text()
        self.assertIn(
            "checkpoint_lifetime:enum{leased,caller_bound}=.leased",
            "".join(token.value for token in tokens(io)),
        )
        scopes = Counter()
        for path in storage_sources(ROOT):
            source = path.read_text()
            if "caller_bound" in source:
                root_dir = ROOT if path.is_relative_to(ROOT) else ROOT.parent
                scopes[path.relative_to(root_dir).as_posix()] += sum(
                    token.value == "caller_bound" for token in policy_tokens(source)
                )
        # Only the caller-owned host, simulation, memory and IoStorage
        # adapters can promise an enclosing lifetime without acquiring one.
        self.assertEqual(
            scopes,
            Counter(
                {
                    "antfly-embedded/src/storage/lsm_backend/storage_io.zig": 3,
                    "antfly-embedded/src/storage/lsm_backend.zig": 1,
                    "antfly-embedded/src/storage/host_file_storage.zig": 1,
                    "antfly-embedded/src/storage/sim_runtime.zig": 1,
                }
            ),
        )
        backend = (root / "lsm_backend.zig").read_text()
        pin = function_flow(backend, "pinNativeCheckpoint")
        self.assertIn(
            "self.storage_owner==nullandstorage.vtable.acquire_lease==nulland"
            "storage.vtable.checkpoint_lifetime==.caller_bound",
            pin,
        )
        self.assertLess(
            pin.index("trystorage.acquireLease()"), pin.index("lockBackend(")
        )
        self.assertIn(".storage_lease=lease,", pin)
        owner = backend.split("pub const NativeCheckpoint = struct", 1)[1]
        release = function_flow(owner, "deinit")
        self.assertLess(
            release.index("releaseEnvelope("), release.index("lease.deinit()")
        )
        self.assertLess(
            release.index("run_snapshot_refs.release("), release.index("lease.deinit()")
        )

    def test_new_checkpoint_and_retention_sites_require_review(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp) / "pkg"
            expected = Counter()
            for package in ("raft", "quepaxa", "replication"):
                path = f"antfly/src/{package}/future/checkpoint.zig"
                (root / path).parent.mkdir(parents=True)
                (root / path).write_text(
                    """
                    const private = staging;
                    const staging: type = @import("../../storage/snapshot_files.zig");
                    fn stage() !void {
                        const src = try dir.openFile(io, name, .{});
                        const tmp = try private.create(io, dir, name, .exclusive);
                        try tmp.writePositionalAll(io, header, 0);
                        try tmp.writePositionalAll(io, payload, offset);
                        try @field(private, "retain")(io, dir, name, out, target);
                        try private.replaceControl(io, dir, name, bytes, null);
                        _ = try alloc.create(Entry);
                    }
                    test "fixture" { _ = try staging.create(io, dir, name, .replace); }
                    """
                )
                expected.update(
                    (path, "stage", op)
                    for op in (
                        "openFile",
                        "snapshot_files.create",
                        "writePositionalAll",
                        "writePositionalAll",
                        "snapshot_files.retain",
                        "snapshot_files.replaceControl",
                    )
                )
            # An index can retain another generation without opening it.
            path = "antfly-embedded/src/storage/db/derived/new_index.zig"
            (root / path).parent.mkdir(parents=True)
            (root / path).write_text(
                """
                fn keep() !void {
                    try dir.hardLink(from, dst, to, io, .{});
                    const stage = @import("antfly_runtime_fs").snapshot_files.createFile;
                }
                """
            )
            expected[path, "keep", "hardLink"] += 1
            expected[path, "keep", "snapshot_files.createFile"] += 1
            expected[path, "keep", "createFile"] += 1
            self.assertEqual(Counter(storage_io_sites(root)), expected)

    def test_new_mappings_reopen_the_pinned_snapshot_before_replay(self):
        base = ROOT / "antfly/src"
        shared = (base / "storage/snapshot_files.zig").read_text()
        reopen = function_flow(shared, "reopenForMapping")
        sequence = [
            "trypublished.requireCurrent(io,dir)",
            "tryPublished.openFile(io,dir,published.path,null,error.SourceFileChanged)",
            "errdeferreader.file.close(io)",
            "if(!sameVersion(published.before,reader.before))returnerror.SourceFileChanged",
            "tryreader.requireCurrent(io,dir)",
            "returnreader",
        ]
        positions = [reopen.index(step) for step in sequence]
        self.assertEqual(positions, sorted(positions))
        # A fresh upload must never be mapped through its writable descriptor.
        # A retry already selected the read-only committed publication.
        raft = (base / "raft/storage/file_snapshot_store.zig").read_text()
        commit = function_flow(raft, "commitSelected")
        self.assertIn(
            "constreader=if(publish)trysnapshot_files.reopenForMapping("
            "io(self),.cwd(),publication)elsepublication;",
            commit,
        )
        self.assertIn(
            "reader.file.handle,",
            commit.split("std.posix.mmap(", 1)[1].split(");", 1)[0],
        )
        quepaxa = (base / "data/quepaxa_replica.zig").read_text()
        install = function_flow(quepaxa, "restoreSuccessorApplication")
        replay = install.split(
            "constreader=trysnapshot_files.reopenForMapping(io,dir,publication);", 1
        )[1]
        self.assertIn(
            "observer,reader.file,image,",
            replay.split("Checkpoint.openNativeSnapshotFile(", 1)[1].split(");", 1)[0],
        )

    def test_replica_cursor_publication_preserves_the_uncertain_outcome_boundary(self):
        base = ROOT / "antfly/src"
        shared = (base / "storage/snapshot_files.zig").read_text()
        control = function_flow(shared, "replaceControl")
        sequence = [
            ".createFileAtomic(",
            ".permissions=permissions",
            ".writeStreamingAll(",
            ".file.sync(io)",
            "started.*=true",
            "staged.replace(io)",
            "syncDirectoryHandlePortable(io,staged.dir)",
        ]
        positions = [control.index(step) for step in sequence]
        self.assertEqual(positions, sorted(positions))
        wal = (base / "raft/storage/wal_replica_state.zig").read_text()
        body = function_flow(wal, "writeAppliedWatermark")
        self.assertIn("if(self.managed_wal){_=tryself.wal.append(&payload);}", body)
        self.assertIn("elsetrysnapshot_files.replaceControl(", body)
        voter = (base / "quepaxa/voter_wal.zig").read_text()
        self.assertIn(
            "snapshot_files.replaceControl(io,root,selected_name,&bytes,replacement_attempted)",
            function_flow(voter, "publishTracked"),
        )
        handoff = (base / "quepaxa/handoff_client.zig").read_text()
        save = function_flow(handoff, "save")
        self.assertLess(
            save.index("spool.sync(io)"), save.index("snapshot_files.replaceControl(")
        )

    def test_replica_bootstrap_and_simulation_have_explicit_file_boundaries(self):
        server = (ROOT / "antfly/src/raft/storage/catalog.zig").read_text()
        writer = function_flow(server, "writeCatalogAtomicallyDurableWithFailure")
        self.assertIn("snapshot_files.create(io,.cwd(),tmp_path,.exclusive)", writer)
        self.assertNotIn("createFilePortable(", writer)
        runtime = ROOT.parent / "lib/raft/src/runtime"
        catalog = (runtime / "file_replica_catalog.zig").read_text()
        publish = function_flow(catalog, "writeFileAtomicallyDurable")
        self.assertEqual(publish.count(".permissions=.fromMode(0o600)"), 2)
        simulator = (runtime / "local_snapshot_transport.zig").read_text()
        transport = function_flow(simulator, "transport")
        self.assertLess(
            transport.index(".is_test)@compileError"), transport.index("sendSnapshot")
        )

    def test_voter_capacity_probe_is_private_ephemeral_and_data_independent(self):
        # This inventory exception exercises allocation under disk pressure.
        # It can carry a count but never WAL or snapshot contents.
        wal = (ROOT / "antfly/src/quepaxa/voter_wal.zig").read_text()
        probe = function_flow(wal, "probeWritable")
        self.assertIn("path:[]constu8,bytes:usize)!void", probe)
        self.assertIn(".follow_symlinks=false", probe)
        self.assertIn(
            'dir.createFileAtomic(io,"quepaxa-capacity-probe",'
            ".{.permissions=snapshot_files.permissions});defertmp.deinit(io);",
            probe,
        )
        self.assertIn("std.math.clamp(bytes,1,64*1024)", probe)
        self.assertIn("io.random(page);trytmp.file.writeStreamingAll(io,page);", probe)
        self.assertIn("trytmp.file.sync(io);", probe)
        self.assertNotIn("tmp.link(", probe)
        self.assertNotIn("tmp.replace(", probe)

    def test_storage_and_replica_writers_require_review(self):
        # Review every new sink, including a second invocation inside an
        # existing adapter. Entries are [enclosing function, *operations].
        # A null function denotes a reference at module or container scope.
        reviewed = json.loads(
            Path(__file__).with_name("zig_storage_io.json").read_text()
        )
        expected = Counter(
            (path, function, method)
            for path, calls in reviewed.items()
            for function, *methods in calls
            for method in methods
        )
        actual = Counter(storage_io_sites(ROOT))
        # A diff of both complete inventories can hide the changed sites
        # when CI truncates the failure. Preserve the count at each site.
        if actual != expected:
            self.fail(
                "Review inheritance of storage, staging and key dependencies. "
                f"New I/O {actual - expected}. Removed {expected - actual}"
            )

    def test_leann_statement_pin_preserves_generation_and_protection(self):
        graph = (ROOT / "antfly-embedded/src/storage/leann_store.zig").read_text()
        pin = function_flow(graph, "pinStatementClassified")
        self.assertIn(
            "if(!storage.supportsHostPathGenerationPublication())returnpin;", pin
        )
        self.assertIn(
            "openFile(self.io,self.path,.{.follow_symlinks=false,.allow_directory=false})",
            pin,
        )
        same_file = (
            "if(!generation.matches(tryfile.stat(self.io)))"
            "returnerror.DenseSnapshotNeedsPrimary;"
        )
        self.assertIn(
            same_file + "pin.file=file;pin.generation=generation;"
            "if(self.graph_protection)|*scope|pin.protection=scope;returnpin;",
            pin,
        )

        # Replacing the publication must not redirect an existing reader.
        # Enrolled files only reach the decoder through the authenticated stream.
        reader = function_flow(
            graph.split("pub const StatementPin = struct", 1)[1], "reader"
        )
        self.assertNotIn(".openFile(", reader)
        self.assertIn(
            same_file + "if(self.protection)|scope|{"
            "tryview.readProtectedFile(file,generation.size,scope);}else{",
            reader,
        )
        protected = function_flow(graph, "readProtectedFile")
        self.assertIn("trygraph_cipher.Reader.open(source,scope,", protected)
        self.assertIn("self.readCheckedGraph(&stream.reader,len,true)", protected)

    def test_query_cut_retry_preserves_bound_storage(self):
        db = (ROOT / "antfly-embedded/src/storage/db/db.zig").read_text()
        capture = function_flow(db, "captureQueryCutInternal")
        self.assertIn(
            "self.captureQueryCutAttempt(io,request,token,control.deadline_ns,publish,&profile)",
            capture,
        )
        attempt = function_flow(db, "captureQueryCutAttempt")
        # The fallback filesystem view is only for reference discovery.
        # A custom owner must retain its own storage and identity on retries.
        reference = (
            "if(tryrepository.reference(io,request,self.core.identity_namespace,"
            "storage,token))return;"
        )
        self.assertIn(
            "if(self.primary_lsm_storage)|storage|{reference_checked=true;" + reference,
            attempt,
        )
        self.assertIn(
            "if(publishand!reference_checked)if(self.backend_runtime.query_cut_repository)"
            "|repository|{varnative=lsm_backend_mod.storage_io.IoStorage.init(io);"
            "conststorage=self.primary_lsm_storageorelsenative.storage();" + reference,
            attempt,
        )

    def test_database_root_file_access_requires_review(self):
        # The private index guard covers subdirectories. Production index
        # builders and transfer adapters also live directly under storage/db.
        # Count individual calls so a new write in an existing adapter also
        # requires review. Includes fixture helpers outside Zig test blocks.
        root = ROOT / "antfly-embedded/src/storage/db"
        methods = WRITERS | {
            "openFile",
            "openFileAbsolute",
            "openFilePortable",
            "createFilePortable",
            "setLength",
        }
        reviewed = {
            "backfill_state.zig": {
                ("writeStateFile", "createFilePortable"): 1,
                ("publishEncodedWithIo", "beginAtomicWrite"): 1,
            },
            "core.zig": {
                ("importStoreSnapshotWithIo", "openFile"): 1,
                ("writeLogicalSnapshotManifest", "createFilePortable"): 1,
                ("materializeWithSink", "createFilePortable"): 1,
                ("writeFileAbsolute", "createFilePortable"): 1,
            },
            "db.zig": {
                ("writeRestoreMarkerAtomicWithIo", "createFilePortable"): 1,
                (None, "NativeStorage"): 1,
                ("openSourceVectorsObserved", "NativeStorage"): 3,
                ("exportBackupCohortPortable", "NativeStorage"): 1,
                ("captureQueryCutAttempt", "IoStorage"): 1,
                ("restoreSnapshotStoreTo", "openFile"): 1,
                ("materializeRestoreSourceDecoder", "openFile"): 1,
                ("copyFileIfPresent", "openFileAbsolute"): 1,
                ("copyFileIfPresent", "createFilePortable"): 1,
                ("acquirePortableImportStageLease", "createFile"): 1,
                ("acquirePortableImportStageLease", "writePositionalAll"): 1,
                ("scavengePortableImportStages", "openFile"): 1,
                ("writeRawProjectionCheckpointSidecarForTest", "createFilePortable"): 1,
                ("verifyManagedDirectoryCheckpointRecovery", "writeFile"): 4,
                ("testStorageKeyring", "writeFile"): 1,  # Temporary test keyring.
                ("corruptNonEmptyFilesUnderDir", "writeFile"): 1,
                ("testLeannNativeSnapshot", "NativeStorage"): 1,
                ("copyFrozenPassageShard", "copyFile"): 1,
                ("prepare", "openFile"): 1,
                ("prepare", "mmap"): 1,
            },
            "generation_lifecycle.zig": {
                ("openPathLockWithIo", "createFile"): 1,
                ("writePublicationMarker", "createFilePortable"): 1,
                ("writeCleanupIntent", "createFilePortable"): 1,
                ("deleteRetiredGenerationPaths", "createFile"): 1,
                ("syncTreePortableWithCancellation", "openFileAbsolute"): 1,
                ("syncTreePortableWithCancellation", "openFile"): 1,
            },
            "managed_primary_transfer.zig": {
                ("readControl", "openFile"): 1,
                ("copyRuns", "openFile"): 1,
                ("copyRuns", "createFile"): 1,
                ("enrollPinnedPrimary", "openFile"): 1,
                ("enrollPinnedPrimary", "createFile"): 1,
                ("enrollPinnedPrimary", "writeFile"): 2,
                ("verifyCheckpointWithAnchor", "openFile"): 1,
                ("writeHistoricalRestore", "writeFile"): 2,
            },
            "native_audit_tree.zig": {("open", "openFile"): 1},
            "native_backup.zig": {
                ("copyArtifact", "openFileAbsolute"): 1,
                ("copyArtifact", "openFile"): 1,
                ("copyArtifact", "createFile"): 1,
                ("copyLeasedPrefixDurable", "createFile"): 1,
                ("statRegularFile", "openFileAbsolute"): 1,
                ("statRegularFile", "openFile"): 1,
                ("hashFile", "openFileAbsolute"): 1,
                ("hashFile", "openFile"): 1,
                ("readFileAlloc", "openFileAbsolute"): 1,
                ("readFileAlloc", "openFile"): 1,
                ("writeFileDurable", "createFile"): 1,
                ("reopenStagingFile", "openFile"): 1,
            },
            "native_backup_origin.zig": {("loadInstallation", "openFile"): 1},
            "native_backup_seal.zig": {("acquire", "createFile"): 1},
            "native_query_cut.zig": {
                ("readLeasePath", "createFile"): 1,
                ("lock", "createFile"): 1,
                ("discardInvalidCache", "createFile"): 1,
                ("admitPass", "createFile"): 2,
            },
            "native_query_cut_gc.zig": {("step", "createFile"): 2},
            "native_query_remote_storage.zig": {("linkedPageSlice", "openFile"): 1},
            "online_merge_snapshot.zig": {("executeJson", "openFile"): 1},
            "passage_cold_cover.zig": {("seal", "writeStreamingAll"): 1},
            "root_audit_checkpoint_io.zig": {
                ("read", "openFile"): 1,
                ("write", "createFile"): 1,
                ("open", "createFile"): 1,
                ("open", "openFile"): 1,
            },
            "root_identity.zig": {
                ("installStaged", "createFile"): 1,
                ("installStaged", "writeStreamingAll"): 1,
                ("createLocked", "createFilePortable"): 2,
                ("writePath", "createFilePortable"): 1,
            },
            "root_signing_identity.zig": {
                ("createLocked", "createFilePortable"): 2,
                ("loadPath", "openFile"): 1,
                ("writePath", "createFilePortable"): 1,
                ("writePath", "writePositionalAll"): 1,
            },
            "source_artifact_file.zig": {
                ("logicalSize", "openFile"): 1,
                ("initInternal", "setLength"): 1,
                ("initInternal", "writePositionalAll"): 1,
                ("append", "writePositionalAll"): 2,
                ("sync", "setLength"): 1,
            },
            "source_artifact_transfer.zig": {
                ("read", "openFile"): 1,
                ("receive", "openFile"): 2,
                ("receive", "createFile"): 1,
            },
            "source_pin.zig": {
                ("preparePublication", "createFile"): 1,
                ("tryCleanupLock", "createFile"): 1,
            },
            "test_support.zig": {("corruptNonEmptyFilesUnderDir", "writeFile"): 1},
        }
        staged = function_flow(
            (root / "root_identity.zig").read_text(), "installStaged"
        )
        self.assertIn(".exclusive=true,.permissions=.fromMode(0o600)", staged)
        self.assertIn("file.writeStreamingAll(io,&encode(state))", staged)
        self.assertIn("file.sync(io)", staged)
        actual = {}
        for path in root.glob("*.zig"):
            calls = Counter(operations(path.read_text(), methods))
            if calls:
                actual[path.name] = calls
        self.assertEqual(reviewed.keys(), actual.keys())
        for module, calls in actual.items():
            with self.subTest(module=module):
                self.assertEqual(calls, reviewed[module])

    def test_rewrite_tail_inherits_target_mount_for_payload_and_directory(self):
        storage = ROOT / "antfly-embedded/src/storage"
        control = (ROOT / "antfly/src/storage/restore_owner.zig").read_text()
        self.assertIn(
            "storage_rewrite_tail_spool.receive(alloc,env.io,"
            "target.core.primary_store_owner.storageMount(),",
            function_flow(control, "executeResident"),
        )
        spool = (storage / "rewrite_tail_spool.zig").read_text()
        receive = function_flow(spool, "receive")
        self.assertIn("switch(mount.indexes())", receive)
        self.assertIn(
            ".scratch_only=>mount.journal()orelsereturnerror.LsmWalKeyRequired", receive
        )
        self.assertIn(".directory=>|key|key", receive)
        write = function_flow(spool, "receiveScoped")
        self.assertIn("Artifact.initScoped(alloc,io,file,owner,pin,", write)
        self.assertIn("checkpoint.seal(alloc,&child,descriptor)", write)
        self.assertIn("archive.appendFragment(chunk.data)", write)
        self.assertNotIn("file.writePositional", write)
        self.assertNotIn("file.readPositional", write)
        reader = (storage / "retained_spool_view.zig").read_text()
        self.assertIn(
            "checkpoint.open(alloc,&child,encoded)", function_flow(reader, "open")
        )
        self.assertIn(
            "self.archive.reader().readAt(", function_flow(reader, "readChunk")
        )
