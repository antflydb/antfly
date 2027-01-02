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

"""Tier 1 rows against their references on one CUDA host, back to back.

    sweep.py --ours BIN [--main BIN] --inputs DIR --work DIR [--groups a,b|all]
             [--profile auto|off|always] [--behind 1.03] [--quick] [--arms a,b]

Each group (rows.py) is one model: under the GPU lock (fcntl on
~/gpu-timing.lock, the lock `flock` takes; held per group, never for the
whole sweep) it starts our warm server and runs every case, stops it, then
does the same for each reference (whisper.cpp, PyTorch in process through
ref_torch.py, vLLM, llama-server) and, with --main, main's server. Every arm
runs in its own session; a sampler sums nvidia-smi's per-process device MiB
over the session and the session's resident MiB (on a unified-memory GPU
pinned host memory is the same physical memory and is not in the device
number, so both are kept). vLLM's device number is its preallocated pool;
its fair memory (weights + non-torch + CUDA graphs + activation peak from its
start-up log, plus the KV the requests used, derived from the checkpoint's
attention layers) is reported separately.

Requests are warm: every arm gets `warm` untimed requests before `n` timed
ones; audio is perturbed by one sample's lowest bit per request so that no
result cache (the diarizer keeps one on disk) answers a repeat. Medians.

When ours is behind the fastest reference by more than --behind on a case
(or with --profile always), ours is started again under `nsys launch`, warmed
up, and that case's timed requests are collected between `nsys start` and
`nsys stop`; the per-kernel summary (`cuda_gpu_kern_sum`) goes to
<work>/profiles/<group>.<case>.csv and its top kernels into the results. The
profiled timings are not used in the table.

Writes <work>/results.jsonl (one record per group) and appends the group's
table to <work>/table.md. GPU utilization before and after each arm is
recorded because other tenants share the device.
"""

import argparse, base64, concurrent.futures, fcntl, json, os, re, signal, statistics, subprocess
import sys, threading, time, urllib.error, urllib.request, uuid, wave

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import rows as ROWS  # noqa: E402

HOME = os.path.expanduser("~")
REF = os.path.join(HOME, "ref")
STORE = os.path.join(HOME, ".antfly/inference/models")


# ---------------------------------------------------------------- processes and memory
def gpu_util():
    try:
        return subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=utilization.gpu",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=10,
        ).stdout.strip()
    except Exception:
        return "?"


def wait_quiet_gpu(samples=3, ceiling=5, limit_s=1800):
    """Wait for `samples` consecutive utilization readings at or below
    `ceiling`% (other tenants share the GPU), at most `limit_s` seconds.
    Returns what was seen, for the log."""
    start, run, seen = time.time(), 0, []
    while time.time() - start < limit_s:
        u = gpu_util()
        seen = (seen + [u])[-samples:]
        run = run + 1 if u.isdigit() and int(u) <= ceiling else 0
        if run >= samples:
            return f"after {time.time() - start:.0f} s ({','.join(seen)}%)"
        time.sleep(2)
    return f"NOT quiet after {limit_s} s (last {','.join(seen)}%)"


def session_pids(sid):
    out = []
    for d in os.listdir("/proc"):
        if d.isdigit():
            try:
                if os.getsid(int(d)) == sid:
                    out.append(int(d))
            except OSError:
                pass
    return out


class Sampler(threading.Thread):
    def __init__(self, sid):
        super().__init__(daemon=True)
        self.sid, self.dev, self.rss, self.stop_ = sid, 0, 0, False

    def mark(self):
        self.dev_mark, self.rss_mark = self.dev, self.rss

    def run(self):
        while not self.stop_:
            pids = set(session_pids(self.sid))
            d = 0
            try:
                q = subprocess.run(
                    [
                        "nvidia-smi",
                        "--query-compute-apps=pid,used_memory",
                        "--format=csv,noheader,nounits",
                    ],
                    capture_output=True,
                    text=True,
                    timeout=10,
                ).stdout
                for line in q.splitlines():
                    p, _, m = line.partition(",")
                    if p.strip().isdigit() and int(p) in pids and m.strip().isdigit():
                        d += int(m)
            except Exception:
                pass
            r = 0
            for p in pids:
                try:
                    for line in open(f"/proc/{p}/status"):
                        if line.startswith("VmRSS:"):
                            r += int(line.split()[1]) // 1024
                except OSError:
                    pass
            self.dev, self.rss = max(self.dev, d), max(self.rss, r)
            time.sleep(0.25)


class Proc:
    """One arm's process in its own session, with a memory sampler."""

    def __init__(self, argv, log, env=None, cwd=None):
        self.log = log
        self.p = subprocess.Popen(
            argv,
            stdout=open(log, "w"),
            stderr=subprocess.STDOUT,
            env={**os.environ, **(env or {})},
            cwd=cwd,
            start_new_session=True,
        )
        self.s = Sampler(self.p.pid)
        self.s.start()

    def alive(self):
        return self.p.poll() is None

    def stop(self):
        self.s.stop_ = True
        try:
            os.killpg(self.p.pid, signal.SIGTERM)
            self.p.wait(30)
        except Exception:
            pass
        try:
            os.killpg(self.p.pid, signal.SIGKILL)
        except Exception:
            pass
        return {"peak_device_mib": self.s.dev, "peak_rss_mib": self.s.rss}


def wait_http(url, proc, secs, ok=lambda code, body: code == 200):
    for _ in range(int(secs * 2)):
        if not proc.alive():
            raise RuntimeError(f"exited during start: see {proc.log}")
        try:
            with urllib.request.urlopen(url, timeout=5) as r:
                if ok(r.status, r.read()):
                    return
        except (
            urllib.error.HTTPError
        ) as e:  # it answered: up unless the check wants a body
            if ok(e.code, b""):
                return
        except Exception:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"no answer from {url} after {secs}s: see {proc.log}")


def post(url, body, ctype="application/json", timeout=3600):
    data = body if isinstance(body, bytes) else json.dumps(body).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": ctype})
    t = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            raw = r.read()
    except urllib.error.HTTPError as e:
        raise RuntimeError(
            f"HTTP {e.code} from {url}: {e.read()[:600].decode(errors='replace')}"
        )
    return (time.perf_counter() - t) * 1e3, json.loads(raw)


# ---------------------------------------------------------------- inputs
def b64(path):
    return base64.b64encode(open(path, "rb").read()).decode()


def wav_seconds(path):
    with wave.open(path) as w:
        return w.getnframes() / w.getframerate()


# ---------------------------------------------------------------- arms
class Arm:
    name = "?"

    def __init__(self, g, work):
        self.g, self.work = g, work

    def start(self):
        pass

    def stop(self):
        return {}

    def run_case(self, case, i):
        raise NotImplementedError


class OursArm(Arm):
    def __init__(self, g, work, binary, label, port, nsys_session=None):
        super().__init__(g, work)
        self.binary, self.name, self.port, self.nsys = binary, label, port, nsys_session
        self.url = f"http://127.0.0.1:{port}"

    def start(self):
        argv = [
            self.binary,
            "run",
            "--port",
            str(self.port),
            "--max-loaded-models",
            "1",
        ] + self.g.get("ours_args", [])
        if self.nsys:
            argv = (
                [
                    "nsys",
                    "launch",
                    "--trace=cuda",
                    "--cuda-graph-trace=node",  # replayed decode graphs: their kernels, not one graph row
                    f"--session-new={self.nsys}",
                ]
                + argv
            )
        env = {
            "ANTFLY_INFERENCE_REQUIRED_BACKEND": "cuda",
            "ANTFLY_INFERENCE_PREFERRED_BACKEND": "cuda",
            **self.g.get("ours_env", {}),
            # SWEEP_OURS_ENV='{"NAME": "value"}' probes a route switch on our server (not main's)
            **(
                json.loads(os.environ.get("SWEEP_OURS_ENV") or "{}")
                if self.name.startswith("ours")
                else {}
            ),
        }
        self.proc = Proc(
            argv, os.path.join(self.work, f"{self.g['name']}.{self.name}.log"), env
        )
        wait_http(self.url + "/", self.proc, 120, ok=lambda c, b: True)

    def stop(self):
        return self.proc.stop()

    def run_case(self, case, i):
        fam = self.g["family"]
        conc = case.get("concurrency", 1)
        if conc > 1:

            def one(k):
                return post(
                    self.url + ROWS.ours_path(fam),
                    ROWS.ours_body(self.g, case, i * conc + k),
                )

            t = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(conc) as ex:
                outs = list(ex.map(one, range(conc)))
            return (time.perf_counter() - t) * 1e3, ROWS.ours_canon(fam, outs[0][1])
        ms, r = post(self.url + ROWS.ours_path(fam), ROWS.ours_body(self.g, case, i))
        return ms, ROWS.ours_canon(fam, r)


class WhisperCppArm(Arm):
    name = "whisper.cpp"

    def __init__(self, g, work, port, model):
        super().__init__(g, work)
        self.port, self.model = port, model

    def start(self):
        b = os.path.join(REF, "whisper.cpp-build/bin")
        self.proc = Proc(
            [
                f"{b}/whisper-server",
                "-m",
                self.model,
                "--port",
                str(self.port),
                "--host",
                "127.0.0.1",
                "-fa",
                "-bs",
                "1",
                "-bo",
                "1",
                "-t",
                "4",
            ],
            os.path.join(self.work, f"{self.g['name']}.whispercpp.log"),
            {"LD_LIBRARY_PATH": b},
        )
        wait_http(
            f"http://127.0.0.1:{self.port}/", self.proc, 120, ok=lambda c, b: True
        )

    def stop(self):
        return self.proc.stop()

    def run_case(self, case, i):
        long = wav_seconds(case["audio"]) > 30
        bnd = "b" + uuid.uuid4().hex
        fields = {
            "language": "en",
            "temperature": "0",
            "temperature_inc": "0.2",
            "beam_size": "1",
            "best_of": "1",
            "response_format": "verbose_json",
            "no_context": "true",
            "no_timestamps": "false" if long else "true",
        }
        conc = case.get("concurrency", 1)
        if conc > 1:
            # whisper-server takes concurrent requests in turn.
            def one(k):
                return post(
                    f"http://127.0.0.1:{self.port}/inference",
                    self.body(case, i * conc + k, bnd, fields),
                    "multipart/form-data; boundary=" + bnd,
                )

            t = time.perf_counter()
            with concurrent.futures.ThreadPoolExecutor(conc) as ex:
                outs = list(ex.map(one, range(conc)))
            return (time.perf_counter() - t) * 1e3, {
                "text": (outs[0][1].get("text") or "").strip()
            }
        ms, r = post(
            f"http://127.0.0.1:{self.port}/inference",
            self.body(case, i, bnd, fields),
            "multipart/form-data; boundary=" + bnd,
        )
        return ms, {"text": (r.get("text") or "").strip()}

    def body(self, case, i, bnd, fields):
        body = bytearray()
        for k, v in fields.items():
            body += f'--{bnd}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode()
        body += (
            f'--{bnd}\r\nContent-Disposition: form-data; name="file"; filename="a.wav"\r\nContent-Type: audio/wav\r\n\r\n'.encode()
            + ROWS.wav_bytes(case["audio"], i)
            + f"\r\n--{bnd}--\r\n".encode()
        )
        return bytes(body)


class TorchArm(Arm):
    """All cases in one ref_torch.py process; timings come from the process."""

    def __init__(self, g, work, spec, label="pytorch"):
        super().__init__(g, work)
        self.spec, self.name = spec, label

    def run_all(self, cases, quick):
        spec = dict(self.spec)
        spec["cases"] = [
            ROWS.torch_case(self.g, c, quick)
            for c in cases
            if not c.get("skip_" + self.name)
        ]
        sp = os.path.join(self.work, f"{self.g['name']}.{self.name}.spec.json")
        op = os.path.join(self.work, f"{self.g['name']}.{self.name}.out.json")
        json.dump(spec, open(sp, "w"))
        proc = Proc(
            [
                os.path.join(REF, "torch/bin/python"),
                "-I",
                os.path.join(HERE, "ref_torch.py"),
                sp,
                op,
            ],
            os.path.join(self.work, f"{self.g['name']}.{self.name}.log"),
            {
                "GLINER2_PATH": os.path.join(REF, "gliner2-pkg"),
                "HF_HUB_OFFLINE": "1",
                "TRANSFORMERS_OFFLINE": "1",
            },
        )
        proc.p.wait()
        mem = proc.stop()
        try:
            res = json.load(open(op))["cases"]
        except Exception:
            res = {}
        out = {}
        for c in cases:
            r = res.get(c["name"])
            if r is None:
                out[c["name"]] = {"error": f"no result: see {proc.log}"}
            elif "error" in r:
                out[c["name"]] = {"error": r["error"]}
            else:
                out[c["name"]] = {
                    "median_ms": r["median_ms"],
                    "runs_ms": r["runs_ms"],
                    "output": ROWS.torch_canon(self.g["family"], r["output"]),
                    "torch_reserved_mib": r.get("torch_reserved_mib"),
                }
        return out, mem


class ChatServerArm(Arm):
    """llama-server or vLLM, OpenAI chat completions."""

    def __init__(self, g, work, kind, port, label=None):
        super().__init__(g, work)
        self.kind, self.port, self.name = kind, port, label or kind
        self.url = f"http://127.0.0.1:{port}"

    def start(self):
        log = os.path.join(self.work, f"{self.g['name']}.{self.name}.log")
        if self.kind == "llama":
            b = os.path.join(REF, "llama.cpp-build/bin")
            argv = [
                f"{b}/llama-server",
                "-m",
                self.g["gguf"],
                "--mmproj",
                self.g["mmproj"],
                "-ngl",
                "99",
                "-c",
                "8192",
                "--port",
                str(self.port),
                "--host",
                "127.0.0.1",
                "--no-webui",
                "-np",
                "1",
                "--jinja",
            ] + self.g.get("llama_args", [])
            self.proc = Proc(argv, log, {"LD_LIBRARY_PATH": b})
            wait_http(self.url + "/health", self.proc, 300, ok=lambda c, b: b"ok" in b)
        else:
            cwd = os.path.join(self.work, "vllm.cwd")
            os.makedirs(cwd, exist_ok=True)
            argv = [
                os.path.join(REF, "torch/bin/python"),
                "-I",
                "-m",
                "vllm.entrypoints.cli.main",
                "serve",
                self.g["vllm_model"],
                "--served-model-name",
                "ref",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
                "--max-num-seqs",
                "1",
            ] + self.g.get("vllm_args", [])
            cuda = os.environ.get("CUDA_HOME", "/usr/local/cuda-13.2")
            # FlashInfer compiles its kernels at start with ninja (in the venv) and nvcc
            env = {
                "HF_HUB_OFFLINE": "1",
                "TRANSFORMERS_OFFLINE": "1",
                "VLLM_NO_USAGE_STATS": "1",
                "DO_NOT_TRACK": "1",
                "CUDA_HOME": cuda,
                "PATH": f"{REF}/torch/bin:{cuda}/bin:" + os.environ.get("PATH", ""),
            }
            if os.environ.get("VLLM_CPATH"):
                env["CPATH"] = os.environ["VLLM_CPATH"]
            self.proc = Proc(argv, log, env, cwd=cwd)
            wait_http(self.url + "/health", self.proc, 1200)
        self.log = log

    def stop(self):
        m = self.proc.stop()
        if self.kind == "vllm":
            m.update(ROWS.vllm_log_memory(open(self.log, errors="replace").read()))
        return m

    def run_case(self, case, i):
        ms, r = post(
            self.url + "/v1/chat/completions",
            ROWS.chat_body(self.g, case, i, self.kind),
        )
        msg = r["choices"][0]["message"]
        return ms, {
            "text": (msg.get("content") or "").strip(),
            "prompt_tokens": r.get("usage", {}).get("prompt_tokens"),
            "completion_tokens": r.get("usage", {}).get("completion_tokens"),
        }


# ---------------------------------------------------------------- running
def time_arm(arm, cases, quick, log):
    out = {}
    util0 = gpu_util()
    try:
        arm.start()
    except Exception as e:
        log(f"  {arm.name}: start failed: {e}")
        if getattr(arm, "proc", None):
            arm.proc.stop()
        return {c["name"]: {"error": f"start failed: {e}"} for c in cases}, {}, util0
    for c in cases:
        if c.get("skip_" + arm.name):
            continue
        warm, n = (1, 2) if quick else (c.get("warm", 2), c.get("n", 5))
        ts, first = [], None
        try:
            for i in range(warm + n):
                ms, o = arm.run_case(c, i)
                if i >= warm:
                    ts.append(ms)
                    first = o if first is None else first
            out[c["name"]] = {
                "median_ms": statistics.median(ts),
                "runs_ms": [round(x, 2) for x in ts],
                "output": first,
            }
            log(f"  {arm.name} {c['name']}: {statistics.median(ts):.1f} ms")
        except Exception as e:
            out[c["name"]] = {"error": str(e)[:800]}
            log(f"  {arm.name} {c['name']}: ERROR {str(e)[:300]}")
    mem = arm.stop()
    return out, mem, f"{util0}->{gpu_util()}"


def nsys_profile(g, case, binary, work, quick, log):
    sess = f"csw{os.getpid()}"
    arm = OursArm(g, work, binary, "ours-nsys", 18960, nsys_session=sess)
    rep = os.path.join(
        work, "profiles", re.sub(r"[^A-Za-z0-9.]+", "_", f"{g['name']}.{case['name']}")
    )
    os.makedirs(os.path.dirname(rep), exist_ok=True)
    try:
        arm.start()
        for i in range(max(2, case.get("warm", 2))):
            arm.run_case(case, i)
        subprocess.run(
            ["nsys", "start", f"--session={sess}", "-o", rep, "--force-overwrite=true"],
            check=True,
            capture_output=True,
            text=True,
            timeout=120,
        )
        nreq = 2 if quick else min(3, case.get("n", 3))
        walls = [arm.run_case(case, 100 + i)[0] for i in range(nreq)]
        subprocess.run(
            ["nsys", "stop", f"--session={sess}"],
            check=True,
            capture_output=True,
            text=True,
            timeout=600,
        )
    except Exception as e:
        log(f"  profile {case['name']}: {e}")
        return {"error": str(e)[:400]}
    finally:
        try:
            arm.stop()
        except Exception:
            pass
        subprocess.run(
            ["nsys", "shutdown", f"--session={sess}", "--kill=sigkill"],
            capture_output=True,
            timeout=60,
        )
    st = subprocess.run(
        [
            "nsys",
            "stats",
            "--report",
            "cuda_gpu_kern_sum",
            "--format",
            "csv",
            "--force-export=true",
            "--output",
            rep,
            rep + ".nsys-rep",
        ],
        capture_output=True,
        text=True,
        timeout=1200,
    )
    csvs = [
        f
        for f in os.listdir(os.path.dirname(rep))
        if f.startswith(os.path.basename(rep)) and f.endswith(".csv")
    ]
    if not csvs:
        return {"error": "no kernel summary: " + st.stderr[-400:]}
    import csv

    path = os.path.join(os.path.dirname(rep), csvs[0])
    top = []
    allrows = list(csv.DictReader(open(path)))
    gpu_ms = sum(float(r.get("Total Time (ns)", 0) or 0) for r in allrows) / 1e6 / nreq
    launches = sum(int(r.get("Instances", 0) or 0) for r in allrows) / nreq
    for r in allrows[:15]:
        top.append(
            {
                "pct": float(r.get("Time (%)", 0) or 0),
                # per profiled request
                "ms": float(r.get("Total Time (ns)", 0) or 0) / 1e6 / nreq,
                "calls": round(int(r.get("Instances", 0) or 0) / nreq),
                "kernel": (r.get("Name") or "")[:140],
            }
        )
    return {
        "csv": path,
        "top": top,
        "gpu_ms_per_request": round(gpu_ms, 2),
        "launches_per_request": round(launches),
        "wall_ms_profiled": [round(w, 1) for w in walls],
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--ours", required=True)
    ap.add_argument("--main")
    ap.add_argument("--inputs", required=True)
    ap.add_argument("--work", required=True)
    ap.add_argument("--groups", default="all")
    ap.add_argument("--profile", default="auto", choices=["auto", "off", "always"])
    ap.add_argument("--behind", type=float, default=1.03)
    ap.add_argument("--quick", action="store_true")
    ap.add_argument(
        "--arms",
        default="",
        help="only these arms (ours, main, whisper.cpp, pytorch-f16, llama, vllm, ...)",
    )
    ap.add_argument(
        "--cases",
        default="",
        help="only these case names, separated by ';' (names can hold commas: 'image 5,600')",
    )
    ap.add_argument("--lock", default=os.path.join(HOME, "gpu-timing.lock"))
    a = ap.parse_args()
    os.makedirs(a.work, exist_ok=True)
    groups = ROWS.groups(a.inputs)
    names = list(groups) if a.groups == "all" else a.groups.split(",")
    logf = open(os.path.join(a.work, "sweep.log"), "a")

    def log(s):
        line = f"[{time.strftime('%H:%M:%S')}] {s}"
        print(line, flush=True)
        logf.write(line + "\n")
        logf.flush()

    for name in names:
        g = groups[name]
        cases = g["cases"]
        if a.cases:
            cases = [c for c in cases if c["name"] in a.cases.split(";")]
            g = dict(g, cases=cases)
        log(f"group {name}: waiting for the GPU lock")
        with open(a.lock, "w") as lk:
            fcntl.flock(lk, fcntl.LOCK_EX)
            log(f"group {name}: lock held, util {gpu_util()}%")
            rec = {
                "group": name,
                "family": g["family"],
                "time": time.strftime("%Y-%m-%d %H:%M:%S"),
                "arms": {},
            }
            arms = [OursArm(g, a.work, a.ours, "ours", 18950)]
            for r in g["refs"]:
                if r == "whispercpp":
                    arms.append(WhisperCppArm(g, a.work, 18951, g["ggml"]))
                elif r.startswith("torch"):
                    arms.append(
                        TorchArm(g, a.work, g[r], label=g.get(r + "_label", "pytorch"))
                    )
                elif r in ("llama", "vllm"):
                    arms.append(ChatServerArm(g, a.work, r, 18952))
            if a.main:
                arms.append(OursArm(g, a.work, a.main, "main", 18953))
            if a.arms:
                arms = [x for x in arms if x.name in a.arms.split(",")]
            for arm in arms:
                # A fresh salt per arm: the diarizer's result cache is keyed by
                # the audio bytes, and would answer a second server arm.
                ROWS._SALT = tuple(os.urandom(2))
                quiet = wait_quiet_gpu()
                log(f"  {arm.name}: GPU quiet {quiet}")
                if isinstance(arm, TorchArm):
                    util0 = gpu_util()
                    res, mem = arm.run_all(cases, a.quick)
                    util = f"{util0}->{gpu_util()}"
                    for k, v in res.items():
                        log(
                            f"  {arm.name} {k}: "
                            + (
                                f"{v['median_ms']:.1f} ms"
                                if "median_ms" in v
                                else "ERROR " + v["error"][:300]
                            )
                        )
                else:
                    res, mem, util = time_arm(arm, cases, a.quick, log)
                rec["arms"][arm.name] = {"cases": res, "memory": mem, "util": util}
                log(f"  {arm.name}: memory {mem} util {util}")
            ROWS.score(g, rec)
            if a.profile != "off":
                for c in cases:
                    row = rec["rows"][c["name"]]
                    if a.profile == "always" or (row.get("ratio") or 0) > a.behind:
                        log(f"  profiling {c['name']} (ratio {row.get('ratio')})")
                        row["profile"] = nsys_profile(
                            g, c, a.ours, a.work, a.quick, log
                        )
        with open(os.path.join(a.work, "results.jsonl"), "a") as f:
            f.write(json.dumps(rec) + "\n")
        with open(os.path.join(a.work, "table.md"), "a") as f:
            f.write(ROWS.table(g, rec) + "\n")
        log(f"group {name}: done\n" + ROWS.table(g, rec))


if __name__ == "__main__":
    main()
