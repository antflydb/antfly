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

import importlib.util
import json
import os
from pathlib import Path
import sys
import unittest
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "generator", Path(__file__).with_name("generate_go_sdk.py")
)
generator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(generator)


class GeneratorTests(unittest.TestCase):
    def test_host_toolchain_cannot_change_embedded_compression(self):
        with (
            patch.object(Path, "cwd", return_value=Path("/other/sdk/query")),
            patch.dict(
                os.environ, {"GOTOOLCHAIN": "local", "GOWORK": "/other/go.work"}
            ),
            patch.object(
                sys, "argv", ["generate_go_sdk.py", "--config=cfg.yaml", "schema.yaml"]
            ),
            patch.object(generator.subprocess, "run") as run,
        ):
            generator.main()
        args, kwargs = run.call_args
        expected = json.loads(
            (Path(__file__).parent / "ci/toolchain-policy.json").read_text()
        )["go"]["version"]
        self.assertEqual(
            args[0], ["go", "tool", "oapi-codegen", "--config=cfg.yaml", "schema.yaml"]
        )
        self.assertEqual(kwargs["env"]["GOTOOLCHAIN"], "go" + expected)
        self.assertEqual(kwargs["env"]["GOWORK"], "off")
        self.assertTrue(kwargs["check"])

    def test_public_sdk_generation_always_applies_checked_transport_hooks(self):
        sdk_root = Path(generator.__file__).resolve().parents[1] / "go/pkg/sdk"
        with (
            patch.object(Path, "cwd", return_value=sdk_root),
            patch.object(generator, "install_transport") as install,
            patch.object(
                sys, "argv", ["generate_go_sdk.py", "--config=cfg.yaml", "schema.yaml"]
            ),
            patch.object(generator.subprocess, "run") as run,
        ):
            generator.main()
        install.assert_called_once_with(Path("oapi/client.gen.go"))
        self.assertEqual(len(run.call_args_list), 2)
        first, hooks = run.call_args_list
        self.assertEqual(hooks.args[0], ["go", "run", "./internal/gensqlpolicy"])
        self.assertEqual(first.kwargs["env"], hooks.kwargs["env"])
        self.assertTrue(hooks.kwargs["check"])

    def test_transport_hook_failure_fails_generation(self):
        sdk_root = Path(generator.__file__).resolve().parents[1] / "go/pkg/sdk"
        failure = generator.subprocess.CalledProcessError(1, "gensqlpolicy")
        with (
            patch.object(Path, "cwd", return_value=sdk_root),
            patch.object(generator, "install_transport") as install,
            patch.object(sys, "argv", ["generate_go_sdk.py"]),
            patch.object(generator.subprocess, "run", side_effect=[None, failure]),
        ):
            with self.assertRaises(generator.subprocess.CalledProcessError):
                generator.main()
        install.assert_called_once_with(Path("oapi/client.gen.go"))

    def test_generated_transport_targets(self):
        root = Path(generator.__file__).resolve().parents[1] / "go/pkg/sdk"
        for subdir, output in (
            ("admin", "oapi/client.gen.go"),
            ("query", "query.gen.go"),
        ):
            with (
                self.subTest(subdir=subdir),
                patch.object(Path, "cwd", return_value=root / subdir),
                patch.object(generator, "install_transport") as install,
                patch.object(generator.subprocess, "run") as run,
            ):
                generator.main()
                install.assert_called_once_with(Path(output))
                run.assert_called_once()

    def test_generated_transport_requires_one_default(self):
        imports = '\t"github.com/getkin/kin-openapi/openapi3"\n'
        constructor = (
            "if client.Client == nil {\n\t\tclient.Client = &http.Client{}\n\t}"
        )
        path = Path("client.gen.go")
        with (
            patch.object(Path, "read_text", return_value=imports + constructor) as read,
            patch.object(Path, "write_text") as write,
        ):
            generator.install_transport(path)
            result = write.call_args.args[0]
            self.assertIn("hybridtls.DefaultClient()", result)
            self.assertIn("client.Client.(*http.Client)", result)
            self.assertNotIn("&http.Client{}", result)
            for source in (
                imports,
                constructor,
                imports + constructor * 2,
                imports * 2 + constructor,
            ):
                read.return_value = source
                with self.assertRaises(RuntimeError):
                    generator.install_transport(path)
            write.assert_called_once()
