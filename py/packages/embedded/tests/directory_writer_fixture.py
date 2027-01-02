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

"""Stable C ABI helpers for directory owners released before this Python binding."""

import subprocess
import sys

import pytest

import antfly_embedded

HISTORICAL_DIRECTORY_ABI = r"""
import ctypes, json, struct, sys
class Slice(ctypes.Structure):
    _fields_ = [("ptr", ctypes.c_void_p), ("len", ctypes.c_size_t)]
class Buffer(ctypes.Structure):
    _fields_ = [("ptr", ctypes.c_void_p), ("len", ctypes.c_size_t)]
lib = ctypes.CDLL(sys.argv[1])
lib.antfly_open_options_size.restype = ctypes.c_uint32
lib.antfly_open_options_init.argtypes = [ctypes.c_void_p]
lib.antfly_open_options_init.restype = ctypes.c_int
lib.antfly_db_open_with_options.argtypes = [ctypes.c_char_p, ctypes.c_void_p, ctypes.POINTER(ctypes.c_void_p)]
lib.antfly_db_open_with_options.restype = ctypes.c_int
lib.antfly_db_batch_json.argtypes = [ctypes.c_void_p, Slice, ctypes.POINTER(Buffer)]
lib.antfly_buffer_free.argtypes = [ctypes.POINTER(Buffer)]
lib.antfly_db_batch_json.restype = ctypes.c_int
lib.antfly_db_add_index_json.argtypes = [ctypes.c_void_p, Slice]
lib.antfly_db_add_index_json.restype = ctypes.c_int
lib.antfly_db_run_until_idle.argtypes = [ctypes.c_void_p]
lib.antfly_db_run_until_idle.restype = ctypes.c_int
lib.antfly_db_close.argtypes = [ctypes.c_void_p]
handle = ctypes.c_void_p()
options = ctypes.create_string_buffer(lib.antfly_open_options_size())
assert lib.antfly_open_options_init(options) == 0
# Stable ABI prefix: abi_size, storage_kind, open_mode, profile. Keep the
# historical library's own ABI size and initialize every other field there.
struct.pack_into("=I", options, 12, 1)  # hosted; default storage is directory
"""


def stage_directory_replacement_with_live_writer(previous, live, target, *, extra_rows=0):
    # A live historical directory writer owns its generation. Current code
    # must reject the transition until that owner closes, before it can expose
    # a new catalog feature to the old writer.
    graph = {"name": "old", "type": "graph", "edge_types": [{"name": "R", "field": "links"}]}
    # Seed with the historical writer too: current full-text artifacts use a
    # newer section format. This case tests fencing a writer already open when
    # a new catalog feature is published, not opening newer index bytes.
    writer_script = (
        HISTORICAL_DIRECTORY_ABI
        + r"""
assert lib.antfly_db_open_with_options(sys.argv[2].encode(), options, ctypes.byref(handle)) == 0
def invoke(name, payload):
    data = json.dumps(payload).encode()
    buffer = ctypes.create_string_buffer(data)
    args = [handle, Slice(ctypes.cast(buffer, ctypes.c_void_p), len(data))]
    output = Buffer()
    if name == "antfly_db_batch_json": args.append(ctypes.byref(output))
    try:
        code = getattr(lib, name)(*args)
    finally:
        if output.ptr: lib.antfly_buffer_free(ctypes.byref(output))
    assert code == 0, (name, code)
invoke("antfly_db_add_index_json", {"name":"old", "type":"graph", "edge_types":[{"name":"R", "field":"links"}]})
invoke("antfly_db_batch_json", {"inserts":{"source":{"links":["before"]}}})
count = int(sys.argv[4])
if count:
    invoke("antfly_db_batch_json", {"inserts":{f"row-{i}":{"ordinal":i} for i in range(count)}})
    invoke("antfly_db_batch_json", {"deletes":["row-0"]})
assert lib.antfly_db_run_until_idle(handle) == 0
print("ready", flush=True)
assert sys.stdin.readline().strip() == "write"
# The rejected transition must leave the original generation writable.
invoke("antfly_db_batch_json", {"inserts":{"source":{"links":[sys.argv[3]]}}})
lib.antfly_db_close(handle)
"""
    )
    writer = subprocess.Popen(
        [sys.executable, "-c", writer_script, previous, str(live), target, str(extra_rows)],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        import select

        assert writer.stdout is not None
        ready, _, _ = select.select([writer.stdout], [], [], 30)
        line = writer.stdout.readline().strip() if ready else ""
        if line != "ready":
            if writer.poll() is None:
                writer.kill()
            _, stderr = writer.communicate(timeout=30)
            pytest.fail(f"previous reader failed to initialize: exit={writer.returncode}, stdout={line!r}\n{stderr}")
        options = antfly_embedded.OpenOptions(
            storage=antfly_embedded.Storage.DIRECTORY, profile=antfly_embedded.Profile.HOSTED
        )
        with pytest.raises(antfly_embedded.BusyError, match="GenerationTransitionActive"):
            antfly_embedded.open_with_options(live, options)
        _, stderr = writer.communicate("write\n", timeout=30)
        assert writer.returncode == 0, stderr
        with antfly_embedded.open_with_options(live, options) as db:
            db.add_index(dict(graph, name="new", replaces="old"))
            assert db.capabilities()["minimum_reader_version"] == 35
        return options
    finally:
        if writer.poll() is None:
            writer.kill()
        writer.wait(timeout=30)
