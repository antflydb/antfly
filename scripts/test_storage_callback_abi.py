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

"""Keep Zig error numbers local to the data and HTTP compilation units."""

import re
import unittest
from pathlib import Path

API = Path(__file__).resolve().parents[1] / "zig/pkg/antfly/src/api"


def source(name):
    return re.sub(r"//[^\n]*", "", (API / name).read_text())


class StorageCallbackTests(unittest.TestCase):
    def struct_body(self, code, name):
        definition = re.search(
            rf"pub const {re.escape(name)} = struct \{{(.*?)\n\}};", code, re.S
        )
        self.assertIsNotNone(definition, f"missing {name} definition")
        return definition[1]

    def test_storage_callbacks_translate_owner_errors(self):
        # Discover the actual types installed in HTTP configuration. A passing
        # same-module handler test cannot detect foreign anyerror values.
        server = source("http_server.zig")
        self.assertIn('const server_contract = @import("server_contract.zig");', server)
        self.assertIn(
            "pub const ApiHttpServerConfig = server_contract.ApiHttpServerConfig;",
            server,
        )
        self.assertRegex(
            self.struct_body(server, "ApiHttpServer"),
            r"(?m)^    cfg: ApiHttpServerConfig,",
        )
        config = self.struct_body(source("server_contract.zig"), "ApiHttpServerConfig")
        ports = re.findall(
            r"\b((?:native_point|native_restore|native_primary|managed_point|managed_range)_\w+|native_backup|managed_file_offer|managed_cohort_attest)"
            r':\s*\?@import\("([^"]+)"\)\.([\w.]*Port)\b',
            config,
        )
        self.assertLessEqual(
            {
                "native_backup",
                "native_primary_prepare",
                "native_primary_mount",
                "native_primary_retirement_drain",
                "native_primary_canceled_restore_drain",
                "native_primary_retirement_applied",
                "native_primary_retirement_fence",
                "native_primary_retirement_support",
                "managed_file_offer",
                "managed_cohort_attest",
                "native_point_read",
                "native_point_write",
                "managed_point_read",
                "managed_point_write",
                "managed_range_read",
                "native_restore_replay",
                "native_restore_progress",
                "native_restore_completion",
            },
            {name for name, _, _ in ports},
        )
        handler_source = source("httpx_handler.zig")
        # Include shared helpers that receive a port from the route handler.
        self.assertNotRegex(handler_source, r"\.invoke_fn\s*\(")
        handlers = handler_source.split("\n    fn ")
        for name, module, port in ports:
            with self.subTest(name=name, module=module, port=port):
                code = source(module)
                if "." in port:
                    container, port = port.split(".")
                    code = self.struct_body(code, container)
                if not re.search(
                    rf"pub const {port} = local\.runtime_callback_abi\.RequestPort\(",
                    code,
                ):
                    # Ports with a specialized signature supply their own bridge.
                    body = " ".join(self.struct_body(code, port).split())
                    self.assertIn("runtime_callback_abi.Boundary(", body)
                    self.assertIn(
                        "boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch",
                        body,
                    )
                    callbacks = re.findall(r"\b(\w+): \*const fn\b", body)
                    self.assertTrue(callbacks)
                    for field in callbacks:
                        self.assertIn(
                            f'Boundary.call("{field.removesuffix("_fn")}", self.boundary_dispatch, self.{field},',
                            body,
                        )
                        self.assertNotRegex(code, rf"\.{field}\s*\(")
                # Calling the function pointer directly skips the wrapper.
                configured = re.compile(rf"\.cfg\.{name}\b")
                owners = [h for h in handlers if configured.search(h)]
                self.assertTrue(owners)
                for handler in owners:
                    self.assertNotRegex(
                        handler, r"\.\w+_fn\s*\(|\bport\.\w+\(port\.ptr"
                    )


if __name__ == "__main__":
    unittest.main()
