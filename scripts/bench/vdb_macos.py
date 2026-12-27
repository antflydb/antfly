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

"""Native standalone lifecycle for the public VectorDBBench workload."""

import ctypes
import hashlib
import os
import platform
import shutil
import subprocess
import sys
import time
from pathlib import Path


# Darwin sys/resource.h rusage_info_v4. Disk bytes attributed to this PID
# cannot establish device request counts or total host I/O.
class Usage(ctypes.Structure):
    _fields_ = [("uuid", ctypes.c_uint8 * 16)] + [
        (name, ctypes.c_uint64)
        for name in """
        user_time system_time pkg_idle_wkups interrupt_wkups pageins wired_size
        resident_size phys_footprint proc_start_abstime proc_exit_abstime
        child_user_time child_system_time child_pkg_idle_wkups child_interrupt_wkups
        child_pageins child_elapsed_abstime diskio_bytesread diskio_byteswritten
        qos_default qos_maintenance qos_background qos_utility qos_legacy
        qos_user_initiated qos_user_interactive billed_system_time serviced_system_time
        logical_writes lifetime_max_phys_footprint instructions cycles billed_energy
        serviced_energy interval_max_phys_footprint runnable_time
        """.split()
    ]


def usage(pid):
    if sys.platform != "darwin":
        raise RuntimeError("native macOS measurements require Darwin")
    call = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True).proc_pid_rusage
    call.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.POINTER(Usage)]
    call.restype = ctypes.c_int
    value = Usage()
    if call(pid, 4, ctypes.byref(value)) != 0:
        err = ctypes.get_errno()
        raise OSError(err, os.strerror(err))
    return value


def sysctl(key):
    return subprocess.check_output(["/usr/sbin/sysctl", "-n", key], text=True).strip()


class NativeServer:
    def __init__(self, root, binary, port, flags):
        usage(os.getpid())
        self.root = root
        self.proc = None
        self.args = [
            str(binary),
            "standalone",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--auth",
            "false",
            "--health",
            "false",
            "--data-dir",
            str(root / "db"),
        ]
        self.env = {
            "PATH": "/usr/bin:/bin:/usr/sbin:/sbin",
            "HOME": str(root),
            "TMPDIR": str(root),
            "ANTFLY_DB_OPEN_PROFILE": "1",
        }
        for option, entry in zip(flags[::2], flags[1::2], strict=True):
            key, sep, value = entry.partition("=")
            if option != "-e" or not sep or not key.startswith("ANTFLY_"):
                raise ValueError("invalid native server option")
            self.env[key] = value
        if (root / "db").exists():
            raise ValueError("native trial requires an empty data directory")
        self.identity = {
            "boot_sha256": hashlib.sha256(
                sysctl("kern.bootsessionuuid").encode()
            ).hexdigest(),
            "os": platform.mac_ver()[0],
            "arch": platform.machine(),
            "model": sysctl("hw.model"),
            "cpu": sysctl("machdep.cpu.brand_string"),
            "memory_bytes": int(sysctl("hw.memsize")),
            "cpus": int(sysctl("hw.logicalcpu")),
            "volume": root.stat().st_dev,
            "adapter_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            "io_scope": "proc_pid_rusage_v4",
            "runs": [],
        }
        self.log = root / "server.log"

    def start(self):
        if self.proc is not None:
            raise RuntimeError("server already started")
        started = time.monotonic_ns()
        with self.log.open("ab") as log:
            self.proc = subprocess.Popen(
                self.args,
                cwd=self.root,
                env=self.env,
                stdin=subprocess.DEVNULL,
                stdout=log,
                stderr=subprocess.STDOUT,
            )
        self.identity["runs"].append({"pid": self.proc.pid, "launched_ns": started})

    def sample(self):
        if self.proc is None or self.proc.poll() is not None:
            raise RuntimeError("native server exited before sampling")
        u = usage(self.proc.pid)
        return {
            "monotonic_ns": time.monotonic_ns(),
            "devices": {},
            "memory": u.phys_footprint,
            "peak": u.lifetime_max_phys_footprint,
            "disk_free": shutil.disk_usage(self.root).free,
            "process": {
                "pid": self.proc.pid,
                "start": u.proc_start_abstime,
                "rss": u.resident_size,
                "pageins": u.pageins,
                "user_time": u.user_time,
                "system_time": u.system_time,
                "read_bytes": u.diskio_bytesread,
                "write_bytes": u.diskio_byteswritten,
            },
        }

    def stop(self):
        proc = self.proc
        if proc is None or proc.poll() is not None:
            raise RuntimeError("native server exited unexpectedly")
        record = self.identity["runs"][-1]
        try:
            try:
                record["before_stop"] = self.sample()
            finally:
                proc.terminate()
                try:
                    proc.wait(timeout=120)
                except subprocess.TimeoutExpired:
                    record["forced_kill"] = True
                    proc.kill()
                    proc.wait()
                    raise
            return str(proc.returncode)
        finally:
            record["exit_code"] = proc.returncode
            record["stopped_ns"] = time.monotonic_ns()
            self.proc = None

    def close(self):
        if self.proc is not None and self.proc.poll() is None:
            self.stop()
