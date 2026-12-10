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

"""Exercise stage framing over real pipes, including a short final prefill chunk."""

import asyncio
import hashlib
import inspect
import os
from pathlib import Path
import json
import socket
import subprocess
import sys
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from benchmark_a4b_pipeline import activation_blocks, benchmark, file_digests
from a4b_pipeline import read_stage_headers, reap_worker
from profile_a4b_decode_relay import echo_worker, measure


class PipelineTest(unittest.TestCase):
    def test_decode_calibration_consumes_complete_relay_result(self):
        worker = (
            "import hashlib, struct, sys\n"
            + inspect.getsource(echo_worker)
            + "\necho_worker()"
        )
        result = asyncio.run(measure(["local", "local"], None, None, 4, worker, True))
        self.assertEqual(len(result["stage_and_transport_seconds"]), 2)
        self.assertGreater(result["decode_seconds"], 0)

    def test_failed_header_read_releases_other_workers_stdout(self):
        async def run():
            closed = asyncio.StreamReader()
            waiting = asyncio.StreamReader()
            closed.feed_eof()
            workers = [SimpleNamespace(stdout=stream) for stream in (closed, waiting)]
            with self.assertRaises(asyncio.IncompleteReadError):
                await read_stage_headers(workers)
            waiting.feed_data(b"ready")
            self.assertEqual(await waiting.readexactly(5), b"ready")

        asyncio.run(run())

    def test_worker_reap_drains_blocked_stdout(self):
        async def run():
            child = await asyncio.create_subprocess_exec(
                sys.executable,
                "-c",
                "import os; os.write(1, b'x' * (1024 * 1024))",
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                limit=1024,
            )
            await child.stdout.readexactly(1)
            await asyncio.wait_for(reap_worker(child), timeout=2)
            self.assertIsNotNone(child.returncode)
            self.assertEqual(await child.stdout.read(), b"")

        asyncio.run(run())

    def test_worker_returns_ordered_binary_digests_for_all_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            paths = [Path(tmp) / "model file", Path(tmp) / "image\nfile"]
            contents = [b"decoder", b"visual input"]
            for path, data in zip(paths, contents):
                path.write_bytes(data)
            digests = asyncio.run(file_digests("local", list(map(str, paths))))
            expected = [hashlib.sha256(data).hexdigest() for data in contents]
            self.assertEqual(digests, expected)

    def test_overlapped_startup_reaps_verified_worker_on_suffix_mismatch(self):
        async def run(directory):
            args = SimpleNamespace(
                worker=[
                    ("local", "worker", "first", "15"),
                    ("local", "worker", "middle", "22"),
                    ("local", "worker", "last", "30"),
                ],
                out_dir=directory,
                image=["invoice", "different", "invoice"],
                sha256="model",
                overlap_verified_startup=True,
                prompt="invoice",
                tokens=1,
                budget_mb=14500,
                prefill_chunk_size=None,
            )
            suffix_started = asyncio.Event()
            children = []
            spawn = asyncio.create_subprocess_exec

            async def launch(*cmd, **kwargs):
                proc = await spawn("/bin/cat", **kwargs)
                children.append(proc)
                if "22:30" in cmd:
                    suffix_started.set()
                return proc

            async def verify(host, paths, known_hosts):
                if paths[0] == "middle":
                    await suffix_started.wait()
                return ["model", paths[1]]

            with (
                patch("a4b_pipeline.file_digests", side_effect=verify),
                patch(
                    "a4b_pipeline.asyncio.create_subprocess_exec", side_effect=launch
                ),
                self.assertRaisesRegex(ValueError, "media bytes differ"),
            ):
                await asyncio.wait_for(benchmark(args), timeout=5)
            self.assertEqual(len(children), 2)
            for child in children:
                self.assertIsNotNone(child.returncode)
                self.assertEqual(await child.stdout.read(), b"")
            self.assertFalse((directory / "stage-1.log").exists())

        with tempfile.TemporaryDirectory() as tmp:
            asyncio.run(run(Path(tmp)))

    def test_public_generation_applies_profile_to_the_correct_workers(self):
        import a4b_pipeline as pipeline

        with tempfile.TemporaryDirectory() as tmp:
            profile = Path(tmp) / "placement.json"
            recorded = dict(
                version=1,
                caller=socket.gethostname(),
                hosts=["first", "second"],
                caller_worker=0,
                worker_known_hosts="/trusted/worker-hosts",
            )
            argv = [
                "model",
                "prompt",
                "--a4b-worker",
                "local",
                "binary",
                "-",
                "15",
                "--a4b-worker",
                "second",
                "binary",
                "-",
                "30",
                "--a4b-sha256",
                "0" * 64,
                "--coordinator-profile",
                str(profile),
            ]
            for selected, first in ((None, "local"), (1, "first")):
                profile.write_text(
                    json.dumps(
                        dict(
                            recorded,
                            coordinator_worker=selected,
                            coalesce_decode=selected is not None,
                        )
                    )
                )
                with (
                    self.subTest(selected=selected),
                    patch.object(sys, "argv", ["antfly"]),
                    patch.object(pipeline, "main", return_value={"text": ""}),
                    patch("builtins.print"),
                ):
                    pipeline.public_generate(argv)
                    run = sys.argv
                    self.assertEqual("--coalesce-decode" in run, selected is not None)
                    self.assertEqual(run[run.index("--worker") + 1], first)
                    self.assertEqual(
                        run[run.index("--worker-known-hosts") + 1],
                        "/trusted/worker-hosts",
                    )
                    self.assertEqual(
                        "--coordinator-worker" in run, selected is not None
                    )
                    if selected is not None:
                        self.assertEqual(
                            run[run.index("--coordinator-worker") + 1], "1"
                        )
            profile.write_text(
                json.dumps(
                    dict(recorded, coordinator_worker=0, hosts=["second", "first"])
                )
            )
            with patch("sys.stderr"), self.assertRaises(SystemExit):
                pipeline.public_generate(argv)

    def test_raw_read_ahead_fetches_the_entire_frame_before_forwarding(self):
        data = bytes(64 * 1024 + 16)
        reader = SimpleNamespace(readexactly=AsyncMock(return_value=data))

        async def receive():
            chunks = activation_blocks(reader, len(data), False, True)
            return [block async for block in chunks]

        blocks = asyncio.run(receive())
        reader.readexactly.assert_awaited_once_with(len(data))
        self.assertEqual(list(map(len, blocks)), [64 * 1024, 16])
        self.assertEqual(b"".join(blocks), data)

    def test_generation_stops_on_eos_and_decodes_the_whole_sequence(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            model = root / "model"
            model.write_bytes(b"fixture")
            worker = root / "worker"
            worker.write_text("""#!/usr/bin/env python3
import hashlib, struct, sys
r, w = sys.stdin.buffer, sys.stdout.buffer
args = sys.argv
lo, hi = map(int, args[args.index('--a4b-pipeline-stage') + 1].split(':'))
limit = int(args[args.index('--max-tokens') + 1])
for flag, value in [('--combined-budget-mb','40960'),('--host-budget-mb','8192'),('--scratch-budget-mb','512')]:
    assert args[args.index(flag) + 1] == value
if '--a4b-text-device-kv' in args:
    assert lo == 1 and hi == 15 and '--video' not in args and '--image' not in args
if '--a4b-media-device-kv' in args:
    assert lo == 1 and hi == 15 and '--video' in args
expected = '16000' if lo == 1 and '--a4b-text-device-kv' in args and 'streamed' in args else '20480'
assert args.count('--backend-budget-mb') == 1 and args[args.index('--backend-budget-mb') + 1] == expected
raw = '--raw-prompt' in args
assert args[1] == 'generate' and '--disable-thinking' in args
import os
if os.environ.get("ANTFLY_METAL_ENABLE_A4B_STAGE_DECODE_FRAME") == "1":
    assert (lo, hi) == (1, 15)
    print("stage-decode-frame enabled", file=sys.stderr)

if '--image' in args or '--video' in args:
    from pathlib import Path
    media = '--image' if '--image' in args else '--video'
    assert Path(args[args.index(media) + 1]).read_bytes() == b'fixture'
    checkpoint = Path(args[args.index('--a4b-stage-expected-gguf') + 1])
    assert checkpoint == Path(args[2]) / 'model' and checkpoint.read_bytes() == b'fixture'
if '--a4b-stage-forwarded-prompt' in args:
    assert lo > 0 and r.read(40) == b'PFX1' + struct.pack('<I',1) + bytes(32)
w.write(struct.pack('<4s7I32s', b'AFS1', lo, hi, 30, 2816, 1, 1, limit, bytes(32)))
w.flush()
mode = r.read(4)
assert mode in (b'GEN1', b'GENF', b'GEZ1', b'GEZF')
if mode.startswith(b'GEZ'):
    import os
    assert os.environ['ANTFLY_A4B_REUSE_DECODE_READBACK'] == '1'
out = []
for step in range(limit):
    h = struct.pack('<II', step + 1, 1)
    if lo:
        position = r.read(4)
        if position == b'\\xff'*4: break
        assert position + r.read(4) == h and len(r.read(11264)) == 11264
    elif step:
        token = r.read(4)
        if token == b'\\xff'*4: break
        assert int.from_bytes(token, 'little') == step - 1
    detail = " input_setup_ns=0 forward_call_ns=1 output_prepare_ns=2" if lo else ""
    print(f"a4b_boundary seq={step + 1} rows=1 prefill={int(step == 0)} input_wait_ns=2 compute_readback_ns=3 write_ns=5{detail}", file=sys.stderr)
    w.write(h)
    if hi < 30:
        w.write(bytes(11264))
    else:
        if mode in (b'GEN1', b'GEZ1') and step == (0 if raw else 3):
            w.write(b'\\xff'*4)
            break
        out.append(step)
        w.write(struct.pack('<I', step))
    w.flush()
if hi == 30:
    # The first three tokens carry individual UTF-8 bytes of one scalar.
    text = bytes([0xe7, 0x8c, 0xab, 0x21][:len(out)])
    w.write(struct.pack('<Q', len(text)) + text)
w.flush()
""")
            worker.chmod(0o755)
            source = (
                Path(__file__).resolve().parents[2] / "src" / "a4b_pipeline.py"
            ).read_text()
            command = [
                sys.executable,
                "-c",
                "import sys; s=sys.argv.pop(1); n={'__name__':'antfly_a4b','_embedded_source':s}; exec(s,n); n['public_generate'](sys.argv[1:])",
                source,
                str(model),
                "Give me the symbol for a cat",
                "--a4b-sha256",
                hashlib.sha256(b"fixture").hexdigest(),
                "--disable-thinking",
                "--trace-shard-boundaries",
                "--print-token-ids",
                "--backend-budget-mb",
                "20480",
                "--combined-budget-mb",
                "40960",
                "--host-budget-mb",
                "8192",
                "--scratch-budget-mb",
                "512",
            ]
            for end in ("1", "15", "30"):
                command += ["--a4b-worker", "local", str(worker), "-", end]
            for name, limit, extra, ids, reason, response in [
                ("normal", 9, [], [0, 1, 2], "stop", "猫"),
                ("coalesced", 9, ["--coalesce-decode"], [0, 1, 2], "stop", "猫"),
                (
                    "deadline",
                    9,
                    ["--a4b-timeout-seconds", "10"],
                    [0, 1, 2],
                    "stop",
                    "猫",
                ),
                (
                    "stage-kv",
                    9,
                    ["--a4b-device-kv-stage", "1", "--a4b-decode-frame-stage", "1"],
                    [0, 1, 2],
                    "stop",
                    "猫",
                ),
                (
                    "streamed-stage-kv",
                    9,
                    [
                        "--resident-stage",
                        "0",
                        "7168",
                        "--streamed-stage",
                        "1",
                        "6144",
                        "--a4b-device-kv-stage",
                        "1",
                        "--stage-memory-limit",
                        "1",
                        "backend",
                        "16000",
                    ],
                    [0, 1, 2],
                    "stop",
                    "猫",
                ),
                ("image", 9, ["--image", str(model)], [0, 1, 2], "stop", "猫"),
                ("video", 9, ["--video", str(model)], [0, 1, 2], "stop", "猫"),
                (
                    "shared-video",
                    9,
                    [
                        "--video",
                        str(model),
                        "--share-media-prompt",
                        "--overlap-verified-startup",
                    ],
                    [0, 1, 2],
                    "stop",
                    "猫",
                ),
                (
                    "video-device-kv",
                    9,
                    ["--video", str(model), "--a4b-device-kv-stage", "1"],
                    [0, 1, 2],
                    "stop",
                    "猫",
                ),
                ("first-eos", 9, ["--raw-prompt"], [], "stop", ""),
                ("eos-at-limit", 4, [], [0, 1, 2], "stop", "猫"),
                ("one-token", 1, [], [0], "length", "\ufffd"),
                (
                    "compressed",
                    9,
                    ["--compress-prefill", "--reuse-decode-readback"],
                    [0, 1, 2],
                    "stop",
                    "猫",
                ),
                (
                    "compressed-fixed",
                    4,
                    ["--compress-prefill", "--reuse-decode-readback", "--ignore-eos"],
                    [0, 1, 2, 3],
                    "length",
                    "猫!",
                ),
                ("fixed", 4, ["--ignore-eos"], [0, 1, 2, 3], "length", "猫!"),
            ]:
                with self.subTest(name=name):
                    receipt = root / f"{name}.json"
                    out_dir = root / f"{name}-workers"
                    proc = subprocess.run(
                        [
                            *command,
                            "--max-tokens",
                            str(limit),
                            "--json-timing",
                            str(receipt),
                            "--a4b-out-dir",
                            str(out_dir),
                            *extra,
                        ],
                        capture_output=True,
                        text=True,
                        timeout=10,
                    )
                    self.assertEqual(proc.returncode, 0, proc.stderr)
                    self.assertEqual(proc.stdout, response + "\n")
                    result = json.loads(receipt.read_text())
                    self.assertEqual(result["token_ids"], ids)
                    if name == "streamed-stage-kv":
                        self.assertEqual(
                            result["stage_residency"][:2],
                            [
                                {"mode": "resident", "budget_mb": 7168},
                                {"mode": "streamed", "budget_mb": 6144},
                            ],
                        )
                    self.assertEqual(
                        result["share_media_prompt"], "--share-media-prompt" in extra
                    )
                    self.assertAlmostEqual(
                        result["verify_through_worker_exit_seconds"],
                        result["verify_seconds"] + result["end_to_end_seconds"],
                    )
                    self.assertAlmostEqual(
                        result["end_to_end_seconds"],
                        result["startup_seconds"]
                        + result["ready_to_last_token_seconds"]
                        + result["last_token_to_worker_exit_seconds"],
                    )
                    self.assertEqual(
                        result["compress_prefill"], "--compress-prefill" in extra
                    )
                    self.assertEqual(
                        result["reuse_decode_readback"],
                        "--reuse-decode-readback" in extra,
                    )
                    if name == "compressed-fixed":
                        wall = result["shard_decode_wall_breakdown"]
                        self.assertEqual(wall["worker_compute_readback_ns"], 27)
                        self.assertEqual(
                            wall["outside_worker_compute_readback_ns"],
                            wall["wall_ns"] - 27,
                        )
                        self.assertEqual(
                            len(result["shard_decode_round_trip_summary"]), 3
                        )
                        for worker, summary in zip(
                            result["shard_decode_frames"],
                            result["shard_decode_round_trip_summary"],
                        ):
                            self.assertEqual(
                                [frame["position"] for frame in worker], [2, 3, 4]
                            )
                            for frame in worker:
                                self.assertGreater(frame["round_trip_ns"], 0)
                                self.assertEqual(frame["compute_readback_ns"], 3)
                                if worker is result["shard_decode_frames"][0]:
                                    self.assertNotIn("forward_call_ns", frame)
                                else:
                                    self.assertEqual(frame["input_setup_ns"], 0)
                                    self.assertEqual(frame["forward_call_ns"], 1)
                                    self.assertEqual(frame["output_prepare_ns"], 2)
                                self.assertEqual(
                                    frame["outside_compute_readback_ns"],
                                    frame["round_trip_ns"] - 3,
                                )
                            self.assertEqual(summary["frames"], 3)
                            self.assertEqual(summary["compute_readback_ns"], 9)
                            self.assertEqual(
                                summary["outside_compute_readback_ns"],
                                sum(f["round_trip_ns"] for f in worker) - 9,
                            )
                            for name, percentiles in summary["percentiles"].items():
                                samples = sorted(frame[name] for frame in worker)
                                self.assertEqual(
                                    percentiles,
                                    {
                                        "p50": samples[1],
                                        "p95": samples[2],
                                        "max": samples[2],
                                    },
                                )
                            self.assertEqual(len(summary["percentiles"]), 3)
                    self.assertEqual(
                        result["overlap_verified_startup"],
                        "--overlap-verified-startup" in extra,
                    )
                    self.assertEqual(len(result["shard_verify_seconds"]), 3)
                    for elapsed in result["shard_verify_seconds"]:
                        self.assertGreater(elapsed, 0)
                        self.assertLessEqual(elapsed, result["verify_seconds"])
                    self.assertEqual(
                        result["decode_frame_stages"], [1] if name == "stage-kv" else []
                    )
                    if name == "stage-kv":
                        self.assertIn(
                            "stage-decode-frame enabled",
                            (out_dir / "stage-1.log").read_text(),
                        )
                    traffic = result["shard_boundary_traffic"]
                    self.assertEqual(len(traffic), 3)
                    for stage in result["shard_worker_timings"]:
                        self.assertEqual(stage["prefill"]["frames"], 1)
                        for phase in stage.values():
                            for key, cost in (
                                ("input_wait_ns", 2),
                                ("compute_readback_ns", 3),
                                ("write_ns", 5),
                            ):
                                self.assertEqual(phase[key], cost * phase["frames"])
                    self.assertEqual(result["coalesce_decode"], name == "coalesced")
                    for stage in traffic[:-1]:
                        self.assertEqual(
                            stage["decode"]["coordinator_packet_wait_ns"] > 0,
                            name == "coalesced",
                        )
                        phase = stage["prefill"]
                        self.assertGreater(phase["coordinator_header_wait_ns"], 0)
                        self.assertGreater(phase["coordinator_send_ns"], 0)
                        self.assertGreaterEqual(
                            phase["activation_forward_ns"], phase["coordinator_send_ns"]
                        )
                    final_stage = traffic[-1]
                    for phase in final_stage.values():
                        self.assertEqual(phase["activation_forward_ns"], 0)
                    feedback = sum(
                        p["token_feedback_messages"] for p in final_stage.values()
                    )
                    stops = sum(p["stop_messages"] for p in final_stage.values())
                    self.assertEqual(feedback, min(len(ids), limit - 1))
                    self.assertEqual(
                        stops, 2 if reason == "stop" and len(ids) + 1 < limit else 0
                    )
                    self.assertEqual(
                        sum(
                            p["coordinator_to_next_bytes"] for p in final_stage.values()
                        ),
                        4 * (feedback + stops),
                    )
                    self.assertEqual(result["finish_reason"], reason)
                    output_decode = result["decode_through_last_output_seconds"]
                    terminal = result["last_output_to_terminal_seconds"]
                    if ids:
                        self.assertAlmostEqual(
                            output_decode + terminal, result["decode_seconds"]
                        )
                        self.assertGreaterEqual(output_decode, 0)
                        if reason == "stop":
                            self.assertGreater(terminal, 0)
                        else:
                            self.assertEqual(terminal, 0)
                    else:
                        self.assertIsNone(output_decode)
                        self.assertIsNone(terminal)
                    self.assertEqual(
                        result["text_device_kv_stages"],
                        [1]
                        if "--a4b-device-kv-stage" in extra and "--video" not in extra
                        else [],
                    )
                    self.assertEqual(
                        result["media_device_kv_stages"],
                        [1] if name == "video-device-kv" else [],
                    )
                    self.assertIn("token_ids:", proc.stderr)

            expired = subprocess.run(
                [*command, "--a4b-timeout-seconds", "0.000001"],
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertNotEqual(expired.returncode, 0)
            self.assertIn("TimeoutError", expired.stderr)
            for invalid in ("0", "-1", "nan", "inf"):
                rejected = subprocess.run(
                    [*command, "--a4b-timeout-seconds", invalid],
                    capture_output=True,
                    text=True,
                    timeout=10,
                )
                self.assertNotEqual(rejected.returncode, 0)
                self.assertIn("finite positive number", rejected.stderr)

    def test_two_stages_return_tokens_only_after_prefill(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            model = root / "fixture"
            model.write_bytes(b"stage protocol fixture")
            worker = root / "stage"
            worker.write_text("""#!/usr/bin/env python3
import os
import struct
import sys

from pathlib import Path
if Path(sys.argv[0]).name == "antfly":
    assert sys.argv[1:3] == ["inference", "generate"]
    del sys.argv[1]
else:
    assert sys.argv[1] == "generate"
reader, writer = sys.stdin.buffer, sys.stdout.buffer
if '--image' in sys.argv or '--video' in sys.argv:
    from pathlib import Path
    kind = '--image' if '--image' in sys.argv else '--video'
    assert Path(sys.argv[sys.argv.index(kind) + 1]).read_bytes() == b'same-media'
    assert Path(sys.argv[2]).is_dir() and '--disable-thinking' in sys.argv
    assert '--raw-prompt' not in sys.argv
else:
    assert '--raw-prompt' in sys.argv
assert sys.argv[sys.argv.index('--kv-budget-mb') + 1] == '5120'
assert sys.argv[sys.argv.index('--prefill-chunk-size') + 1] == '7'
begin, end = map(int, sys.argv[sys.argv.index('--a4b-pipeline-stage') + 1].split(':'))
assert (os.environ.get('ANTFLY_METAL_ENABLE_A4B_SUFFIX_DEVICE_KV') == '1') == ('--video' in sys.argv and begin == 1)
if '--video' in sys.argv and not begin:
    assert sys.argv[sys.argv.index('--a4b-residency-mode') + 1] == 'streamed'
    assert sys.argv[sys.argv.index('--a4b-memory-budget-mb') + 1] == '6144'
else:
    assert sys.argv[sys.argv.index('--a4b-residency-mode') + 1] == 'resident'
for flag in ('ANTFLY_METAL_ENABLE_A4B_HIGH_MEMORY_FAST_PATH', 'ANTFLY_METAL_ENABLE_A4B_PREPARED_DECODE'):
    expected = None if '--video' in sys.argv and not begin else '1'
    assert os.environ.get(flag) == expected
if '--a4b-stage-forwarded-prompt' in sys.argv:
    assert begin and reader.read(40) == b'PFX1' + struct.pack('<I', 9) + bytes(32)
writer.write(struct.pack('<4s7I32s', b'AFS1', begin, end, 30, 2816, 9, 7, 3, bytes(32)))
writer.flush()
mode = reader.read(4)
assert mode in (b'RUN1', b'RUNZ')
for step, (position, rows) in enumerate([(7, 7), (9, 2), (10, 1), (11, 1)]):
    frame = struct.pack('<2I', position, rows)
    activations = b''.join(bytes([(row + step) % 256]) * (2816 * 4) for row in range(rows))
    if mode == b'RUNZ' and step < 2:
        import zlib
        stored = []
        for offset in range(0, len(activations), 65536):
            block = activations[offset:offset+65536]
            low = b''.join(block[i:i+3] for i in range(0, len(block), 4))
            encoded = low + zlib.compress(block[3::4], 1)
            if len(encoded) >= len(block): encoded = block
            stored.append(struct.pack('<I', len(encoded)) + encoded)
        activations = b''.join(stored)
    if begin:
        assert reader.read(8) == frame
        assert reader.read(len(activations)) == activations
    elif step > 1:
        assert struct.unpack('<I', reader.read(4))[0] == step - 1
    if end == 30 and step == 0:
        # Delay the first acknowledgement until the next chunk arrives.
        delayed = frame
        continue
    if end == 30 and step == 1:
        writer.write(delayed)
    writer.write(frame)
    if end < 30:
        writer.write(activations)
    elif position >= 9:
        writer.write(struct.pack('<I', step))
    writer.flush()
""")
            worker.chmod(0o755)
            public_binary = root / "antfly"
            public_binary.symlink_to(worker)
            args = SimpleNamespace(
                worker=[
                    ("local", str(public_binary), str(model), "15"),
                    ("local", str(worker), str(model), "30"),
                ],
                out_dir=root,
                sha256=hashlib.sha256(model.read_bytes()).hexdigest(),
                prompt="test",
                budget_mb=14500,
                kv_budget_mb=5120,
                prefill_chunk_size=7,
                prefill_read_ahead=True,
                share_media_prompt=False,
                image=None,
                video=None,
                tokens=3,
            )
            result = asyncio.run(asyncio.wait_for(benchmark(args), timeout=10))
            self.assertEqual(result["token_ids"], [1, 2, 3])
            self.assertEqual(result["prefill_chunk"], 7)
            first, last = result["prefill_frames_by_stage"]
            for stage in (first, last):
                self.assertEqual(
                    [(f["position"], f["rows"]) for f in stage], [(7, 7), (9, 2)]
                )
                self.assertLessEqual(
                    stage[0]["header_seconds"], stage[1]["header_seconds"]
                )
            for frame in first:
                self.assertLessEqual(
                    frame["header_seconds"], frame["relay_finished_seconds"]
                )
            # The delayed acknowledgement follows the second upstream header.
            self.assertLess(first[1]["header_seconds"], last[0]["header_seconds"])
            self.assertLessEqual(last[-1]["header_seconds"], result["prefill_seconds"])
            stages = result["decode_stage_and_transport_seconds"]
            self.assertEqual(len(stages), 2)
            self.assertTrue(all(value > 0 for value in stages))
            self.assertAlmostEqual(sum(stages), result["decode_seconds"])

            # Exercise the public SSH delegation entry point without a network
            # dependency. The relay starts one local worker and one SSH peer.
            ssh = root / "ssh"
            ssh.write_text("""#!/usr/bin/env python3
import os, shlex, sys
from pathlib import Path
host = sys.argv[sys.argv.index('--') + 1]
assert 'StrictHostKeyChecking=yes' in sys.argv
known_hosts = next(arg.split('=', 1)[1] for arg in sys.argv if arg.startswith('UserKnownHostsFile='))
if host == 'relay.test':
    assert known_hosts == os.environ['TEST_KNOWN_HOSTS']
else:
    assert host == 'peer.test'
    assert known_hosts != os.environ['TEST_KNOWN_HOSTS']
    assert Path(known_hosts).read_bytes() == b'peer.test fixture-key\\n'
argv = shlex.split(sys.argv[-1])
os.execvp(argv[0], argv)
""")
            ssh.chmod(0o755)
            delegated = root / "delegated"
            known_hosts = str(root / "worker host keys")
            Path(known_hosts).write_bytes(b"peer.test fixture-key\n")
            cli = [
                sys.executable,
                str(Path(__file__).with_name("benchmark_a4b_pipeline.py")),
                "--coordinator-worker",
                "0",
                "--worker-known-hosts",
                known_hosts,
                "--worker",
                "relay.test",
                str(public_binary),
                str(model),
                "15",
                "--worker",
                "peer.test",
                str(worker),
                str(model),
                "30",
                "--tokens",
                "3",
                "--prefill-chunk-size",
                "7",
                "--kv-budget-mb",
                "5120",
                "--prompt",
                "test",
                "--sha256",
                args.sha256,
                "--out-dir",
                str(delegated),
            ]
            env = {
                **os.environ,
                "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                "TEST_KNOWN_HOSTS": known_hosts,
            }
            subprocess.run(cli, check=True, capture_output=True, env=env, timeout=20)
            received = json.loads((delegated / "timing.json").read_text())
            self.assertEqual(received["token_ids"], [1, 2, 3])
            self.assertEqual(received["coordinator_worker"], 0)
            self.assertEqual(
                [w[0] for w in received["workers"]], ["relay.test", "peer.test"]
            )
            self.assertGreater(
                received["delegated_request_seconds"], received["end_to_end_seconds"]
            )
            self.assertTrue((delegated / "stage-1.log").is_file())

            failed = root / "failed"
            cli[cli.index("--out-dir") + 1] = str(failed)
            cli[cli.index("--kv-budget-mb") + 1] = "1"
            failed_run = subprocess.run(cli, capture_output=True, env=env, timeout=20)
            self.assertNotEqual(failed_run.returncode, 0)
            # Either worker can report the invalid budget before its peer exits.
            self.assertIn(
                "AssertionError",
                (failed / "stage-0.log").read_text()
                + (failed / "stage-1.log").read_text(),
            )
            self.assertFalse((failed / "timing.json").exists())

            media = [root / "first-copy", root / "second-copy"]
            for f in media:
                f.write_bytes(b"same-media")
            for kind in ("image", "video"):
                with self.subTest(kind=kind):
                    args.out_dir = root / kind
                    args.out_dir.mkdir()
                    args.share_media_prompt = kind == "video"
                    args.suffix_device_kv = kind == "video"
                    if args.suffix_device_kv:
                        args.worker[0] = (*args.worker[0][:3], "1")
                    args.compress_prefill = True
                    args.prefill_read_ahead = kind == "video"
                    args.streamed_stage = [(0, 6144)] if kind == "video" else []
                    setattr(args, kind, list(map(str, media)))
                    with patch.dict(
                        os.environ,
                        {
                            "ANTFLY_METAL_ENABLE_A4B_HIGH_MEMORY_FAST_PATH": "1",
                            "ANTFLY_METAL_ENABLE_A4B_PREPARED_DECODE": "1",
                        },
                    ):
                        result = asyncio.run(
                            asyncio.wait_for(benchmark(args), timeout=10)
                        )
                    self.assertEqual(result["token_ids"], [1, 2, 3])
                    self.assertTrue(result["compress_prefill"])
                    frame = result["prefill_frames_by_stage"][0][0]
                    self.assertLess(
                        frame["wire_payload_bytes"], frame["raw_payload_bytes"]
                    )
                    self.assertEqual(
                        result["media_sha256"],
                        hashlib.sha256(b"same-media").hexdigest(),
                    )
                    self.assertGreaterEqual(
                        result["end_to_end_seconds"],
                        result["time_to_last_token_seconds"],
                    )
                    self.assertGreaterEqual(
                        result["time_to_last_token_seconds"],
                        result["time_to_first_token_seconds"],
                    )
                    setattr(args, kind, None)
            media[1].write_bytes(b"different-media")
            args.image = list(map(str, media))
            with self.assertRaisesRegex(ValueError, "media bytes differ"):
                asyncio.run(benchmark(args))


if __name__ == "__main__":
    unittest.main()
