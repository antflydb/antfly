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

"""Model-only overrides must reach the provider without changing the route."""

import json
import os
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
import requests
from conftest import (
    DEFAULT_ANTFLY_BIN,
    StandaloneAntflyServer,
    inference_public_api_url,
)
from helpers import start_http_server


@pytest.mark.e2e_resource("antfly_process")
def test_speech_model_replacement_on_wire(tmp_path):
    calls = []

    class Speech(BaseHTTPRequestHandler):
        def do_POST(self):
            body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            calls.append(
                (
                    self.path.split("?")[0],
                    self.headers.get("xi-api-key"),
                    body["model_id"],
                )
            )
            self.send_response(200)
            self.send_header("Content-Type", "audio/mpeg")
            self.send_header("Content-Length", "7")
            self.end_headers()
            self.wfile.write(b"fixture")

    with ExitStack() as cleanup:
        provider = cleanup.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Speech))
        thread = start_http_server(provider)
        cleanup.callback(thread.join, 5)
        cleanup.callback(provider.shutdown)
        url = f"http://127.0.0.1:{provider.server_port}"
        model = "eleven_turbo_v2_5"
        cfg = {
            "public_inference": {"enabled": True},
            "text_to_speech": {
                "direct": {
                    "provider": "elevenlabs",
                    "base_url": url,
                    "api_key": "direct-key",
                    "voice_id": "direct",
                    "model_id": "eleven_multilingual_v2",
                },
                "managed": {
                    "provider": "elevenlabs",
                    "model": "connections/voice/models/eleven_multilingual_v2",
                    "voice_id": "managed",
                },
            },
            "connections": {
                "voice": {
                    "kind": "inference",
                    "capabilities": ["models.synthesize"],
                    "inference": {
                        "provider": "elevenlabs",
                        "url": url,
                        "api_key": "managed-key",
                    },
                },
            },
            "model_replacements": {
                "text_to_speech/direct": {"model": model},
                "text_to_speech/managed": {
                    "model": f"connections/voice/models/{model}"
                },
            },
        }
        config = tmp_path / "config.json"
        config.write_text(json.dumps(cfg))
        api = StandaloneAntflyServer(
            os.environ.get("ANTFLY_BIN", str(DEFAULT_ANTFLY_BIN)),
            "127.0.0.1",
            0,
            config_path=config,
        )
        cleanup.callback(api.stop)
        for name in cfg["text_to_speech"]:
            response = requests.post(
                inference_public_api_url(api.url) + "/synthesize",
                json={"model": f"synthesizers/{name}", "text": "hello"},
                timeout=30,
            )
            assert response.status_code == 200, response.text
            assert response.content == b"fixture"
        assert calls == [
            (f"/text-to-speech/{name}", f"{name}-key", model)
            for name in cfg["text_to_speech"]
        ]
