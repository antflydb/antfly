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

"""Record isolated object storage operations through the local hybrid TLS fixture."""

import json
import os
import select
import subprocess
from contextlib import ExitStack, contextmanager
from pathlib import Path

import pytest


@contextmanager
def storage_tls(tmp_path, monkeypatch, record_property, provider, control):
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(Path(__file__).resolve().parents[3] / "scripts"))
        from recovery import loopback_storage

    setting = f"ANTFLY_{provider.upper()}_TEST_TLS_PROXY"
    proxy = os.environ.get(setting)
    if not proxy:
        pytest.skip(f"requires {setting}")
    identity = tmp_path / "identity"
    subprocess.run(
        [proxy, "--generate-test-identity", identity], check=True, timeout=30
    )
    monkeypatch.setenv(
        f"ANTFLY_{provider.upper()}_TLS_CA_FILE", str(identity / "ca.pem")
    )
    monkeypatch.setenv(
        f"ANTFLY_{provider.upper()}_TLS_KEY_EXCHANGE", "require_mlkem1024_mldsa87"
    )
    with ExitStack() as stack:

        def spawn(args, log):
            output = stack.enter_context(log.open("w"))
            process = stack.enter_context(
                subprocess.Popen(
                    args,
                    stderr=output,
                    stdout=subprocess.PIPE,
                    text=True,
                )
            )
            stack.callback(process.terminate)
            return process

        controls = {
            "strict": ([], ""),
            "classical": (["--classical"], ""),
            "mlkem768": (["--mlkem768"], ""),
            "classical-auth": ([], "classical-"),
        }
        endpoints = {}
        for profile, (extra, prefix) in controls.items():
            process = spawn(
                [
                    proxy,
                    f"--{provider}",
                    "--upstream",
                    control,
                    "--cert",
                    identity / f"{prefix}cert.pem",
                    "--key",
                    identity / f"{prefix}key.pem",
                    *extra,
                ],
                tmp_path / profile,
            )
            assert select.select([process.stdout], [], [], 30)[0], (
                "TLS proxy startup timed out"
            )
            endpoint = process.stdout.readline().strip()
            assert (
                endpoint.startswith("https://localhost:")
                and endpoint.removeprefix("https://localhost:").isdigit()
            )
            endpoints[profile] = endpoint
        yield endpoints

    # All proxy traces are now complete, including rejected retries.
    traces = {
        profile: loopback_storage.events(provider, (tmp_path / profile).read_text())
        for profile in controls
    }
    loopback_storage.verify(provider, traces)
    record_property(f"loopback_{provider}_tls", json.dumps(traces, sort_keys=True))
