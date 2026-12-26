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

"""Build an offline consumer of the local Go SDK module archive."""

import os
from pathlib import Path
import shutil
import subprocess

_MODULE = "github.com/antflydb/antfly/go/pkg/sdk"
_VERSION = "v0.0.0-local"

# Use the SDK's pinned x/mod dependency for both packaging and validation.
_PACKER = """package main

import (
    "os"
    "golang.org/x/mod/module"
    "golang.org/x/mod/zip"
)

func main() {
    m := module.Version{Path: os.Args[1], Version: os.Args[2]}
    archive, err := os.Create(os.Args[3])
    if err != nil { panic(err) }
    if err := zip.CreateFromDir(archive, m, "."); err != nil { panic(err) }
    if err := archive.Close(); err != nil { panic(err) }
    if err := zip.Unzip(os.Args[4], m, os.Args[3]); err != nil { panic(err) }
}
"""


def build(root: Path, output: Path) -> tuple[Path, Path]:
    """Package the SDK and compile its JSON-stdin restore client without go.work.

    Dependencies must already be in the Go module cache. No proxy or remote
    module registry is contacted during local qualification.
    """
    sdk = root / "go/pkg/sdk"
    archive = output / f"sdk-{_VERSION}.zip"
    extracted = output / "module"
    executable = output / "restore-replay"
    packer = output / "pack.go"
    packer.write_text(_PACKER, encoding="utf-8")
    env = dict(
        os.environ,
        GOFLAGS="",
        GOWORK="off",
        GOPROXY="off",
        GONOPROXY="none",
        GOTOOLCHAIN="local",
    )
    subprocess.run(
        ["go", "run", "-mod=readonly", packer, _MODULE, _VERSION, archive, extracted],
        cwd=sdk,
        env=env,
        check=True,
    )

    # Compile as a separate application. The packaged SDK's replace directives
    # must not affect resolution of its consumer's dependency graph.
    consumer = output / "consumer"
    consumer.mkdir()
    go_version = next(
        line
        for line in (extracted / "go.mod").read_text(encoding="utf-8").splitlines()
        if line.startswith("go ")
    )
    (consumer / "go.mod").write_text(
        "module restore.local/qualification\n\n"
        f"{go_version}\n\n"
        f"require {_MODULE} {_VERSION}\n"
        f"replace {_MODULE} => ../module\n",
        encoding="utf-8",
    )
    shutil.copyfile(extracted / "go.sum", consumer / "go.sum")
    replay = f"{_MODULE}/testdata/restore-replay"
    paths = subprocess.check_output(
        [
            "go",
            "list",
            "-mod=mod",
            "-f",
            "{{.Dir}}",
            _MODULE,
            f"{_MODULE}/oapi",
            replay,
        ],
        cwd=consumer,
        env=env,
        text=True,
    )
    expected = [extracted, extracted / "oapi", extracted / "testdata/restore-replay"]
    if [Path(line).resolve() for line in paths.splitlines()] != [
        path.resolve() for path in expected
    ]:
        raise RuntimeError("Go restore client resolved outside the packaged SDK")
    subprocess.run(
        [
            "go",
            "build",
            "-mod=readonly",
            "-trimpath",
            "-buildvcs=false",
            "-o",
            executable,
            replay,
        ],
        cwd=consumer,
        env=env,
        check=True,
    )
    return archive, executable
