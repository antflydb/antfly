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

"""Run SDK generation with the policy compiler, including its flate encoder.

Go's compression implementation can change across toolchains. oapi-codegen
embeds compressed specs, so pinning only oapi-codegen does not pin its output.
Consumer Go minimums are independent of this generation toolchain. Public SDK
transport policies are applied in the same invocation, with checked hooks.
"""

import json
import os
from pathlib import Path
import subprocess
import sys


def install_transport(path: Path) -> None:
    """Require the SDK policy on all generated clients, including typed nils."""
    source = path.read_text()
    for old, new in (
        (
            '\t"github.com/getkin/kin-openapi/openapi3"',
            '\t"github.com/antflydb/antfly/go/pkg/sdk/internal/hybridtls"\n'
            '\t"github.com/getkin/kin-openapi/openapi3"',
        ),
        (
            "if client.Client == nil {\n\t\tclient.Client = &http.Client{}",
            "if h, ok := client.Client.(*http.Client); client.Client == nil || (ok && h == nil) {\n"
            "\t\tclient.Client = hybridtls.DefaultClient()",
        ),
    ):
        if source.count(old) != 1:
            raise RuntimeError(f"unexpected generated HTTP client in {path}")
        source = source.replace(old, new)
    path.write_text(source)


def main() -> None:
    policy = json.loads(
        (Path(__file__).parent / "ci/toolchain-policy.json").read_text()
    )
    env = {**os.environ, "GOTOOLCHAIN": "go" + policy["go"]["version"], "GOWORK": "off"}
    subprocess.run(["go", "tool", "oapi-codegen", *sys.argv[1:]], env=env, check=True)
    # The public SDK is only valid after its checked transport hooks run.
    # Keep this in the generator entry point so direct regeneration is safe too.
    sdk_root = Path(__file__).resolve().parents[1] / "go/pkg/sdk"
    output = {
        sdk_root: "oapi/client.gen.go",
        sdk_root / "admin": "oapi/client.gen.go",
        sdk_root / "query": "query.gen.go",
    }.get(Path.cwd().resolve())
    if output:
        install_transport(Path(output))
    if Path.cwd().resolve() == sdk_root:
        subprocess.run(["go", "run", "./internal/gensqlpolicy"], env=env, check=True)


if __name__ == "__main__":
    main()
