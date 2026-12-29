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

"""Build outputs and depfiles share the build runner's working directory."""

from contextlib import nullcontext
import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from jsonschema import Draft4Validator, ValidationError

# The generators are standalone scripts with sibling imports. Support both
# unittest's repository-root module invocation and discovery in scripts/.
with patch.object(sys, "path", [str(Path(__file__).resolve().parent), *sys.path]):
    import join_openapi
    import join_public_openapi
    import yaml_to_json
    from openapi_inputs import load_yaml


class OpenApiBuildPathsTest(unittest.TestCase):
    def test_store_root_fingerprint_required_only_for_fresh_enrollment(self):
        spec = join_public_openapi.join_specs()

        def validator(action, response=False):
            route = spec["paths"][f"/db/v1/store-roots/{action}"]["post"]
            body = route["responses"]["200"] if response else route["requestBody"]
            schema = body["content"]["application/json"]["schema"]
            return Draft4Validator({**schema, "components": spec["components"]})

        historical = {
            "metadata_incarnation": "a" * 32,
            "node_id": 1,
            "store_id": 2,
            "root_incarnation": "3",
            "public_key": "b" * 64,
        }
        identity = {**historical, "pq_key_id": "c" * 64}
        request = {
            "identity": identity,
            "signature": "d" * 128,
            "mldsa87": {"public_key": "e" * 5184, "signature": "f" * 9254},
        }
        enroll = validator("enroll")
        enroll.validate(request)
        with self.assertRaisesRegex(ValidationError, "pq_key_id"):
            enroll.validate({**request, "identity": historical})
        with self.assertRaisesRegex(ValidationError, "mldsa87"):
            enroll.validate({"identity": identity, "signature": request["signature"]})
        for value in (historical, identity):
            validator("enrollment-status").validate(value)
            validator("enrollment-status", response=True).validate(value)

    def test_backup_and_restore_routes_override_ambient_transport_policy(self):
        paths = join_public_openapi.join_specs()["paths"]
        seen = set()
        for path, operations in paths.items():
            if not path.startswith("/db/v1/") or not (
                {"backup", "backups", "restore"} & set(path.split("/"))
            ):
                continue
            for method, operation in operations.items():
                if method not in {"get", "post", "delete", "put", "patch"}:
                    continue
                with self.subTest(path=path, method=method):
                    seen.add(operation["operationId"])
                    policy = operation["x-antfly-client-request-policy"]
                    self.assertEqual(policy["max_retries"], 0)
                    self.assertIs(policy["follow_redirects"], False)
                    self.assertIs(policy["cookies_enabled"], False)
                    if method == "post" and path.endswith("/backup"):
                        responses = operation["responses"]
                        self.assertEqual(
                            responses["503"]["$ref"],
                            "#/components/responses/BackupMetadataUnavailable",
                        )
                        if "/tables/" in path:
                            self.assertEqual(
                                responses["409"]["$ref"],
                                "#/components/responses/TableBackupConflict",
                            )
        self.assertTrue(
            {
                "backup",
                "restore",
                "backupTable",
                "restoreTable",
                "backupNamespaceTable",
                "restoreNamespaceTable",
                "listBackups",
                "listRestoreJobs",
                "getRestoreJob",
                "cancelRestoreJob",
            }.issubset(seen)
        )

    def test_context_extensions_use_generate_namespace_and_preserve_binary_transport(
        self,
    ):
        joined = join_public_openapi.join_specs()
        paths = joined["paths"]
        for action in ("prepare", "checkpoint", "resume"):
            self.assertIn(f"/ai/v1/generate/context/{action}", paths)
            self.assertNotIn(f"/ai/v1/chat/context/{action}", paths)
        checkpoint = paths["/ai/v1/generate/context/checkpoint"]["post"]
        resume = paths["/ai/v1/generate/context/resume"]["post"]
        self.assertIn(
            "application/vnd.antfly.attachments.v1",
            checkpoint["responses"]["200"]["content"],
        )
        self.assertIn(
            "application/vnd.antfly.attachments.v1", resume["requestBody"]["content"]
        )
        self.assertIn("text/event-stream", resume["responses"]["200"]["content"])
        schemas = joined["components"]["schemas"]
        outcomes = schemas["InferenceContextDiagnostics"]["properties"]["tool_results"]
        self.assertEqual(
            outcomes["items"]["$ref"],
            "#/components/schemas/InferenceContextToolResultOutcome",
        )

    def test_decision_alias_matches_canonical_contract(self):
        joined = join_public_openapi.join_specs()
        canonical = joined["paths"]["/ai/v1/decisions"]["post"]
        alias = joined["paths"]["/ai/v1/decide"]["post"]
        for key in ("requestBody", "responses", "security"):
            self.assertEqual(alias.get(key), canonical.get(key))
        self.assertNotEqual(alias["operationId"], canonical["operationId"])
        schemas = joined["components"]["schemas"]
        request = schemas["InferenceDecideRequest"]
        self.assertEqual(request["properties"]["questions"]["type"], "array")
        self.assertIn("input", request["properties"])
        self.assertNotIn("state", request["properties"])
        self.assertNotIn("decisions", schemas["ExtractionObject"]["properties"])
        self.assertNotIn("embedding", schemas["ExtractionOptions"]["properties"])
        self.assertNotIn(
            "similarity_thresholds",
            schemas["ExtractionClassificationSchema"]["properties"],
        )
        self.assertNotIn(
            "similarity", schemas["ExtractionClassification"]["properties"]
        )
        self.assertEqual(
            schemas["ExtractionClassificationSchema"]["properties"]["mode"]["enum"],
            ["single", "multi"],
        )
        acceptance = schemas["EmbeddingDecisionAcceptance"]["properties"]
        self.assertIn("calibration_id", acceptance)
        self.assertIn("second-highest", acceptance["min_margin"]["description"])
        answer_refs = schemas["InferenceDecideAnswer"]["oneOf"]
        self.assertCountEqual(
            [answer["$ref"].rsplit("/", 1)[-1] for answer in answer_refs],
            [
                "GeneratedChoiceAnswer",
                "GeneratedMultiChoiceAnswer",
                "GeneratedPredicateAnswer",
                "GeneratedScoreAnswer",
                "TrainedChoiceAnswer",
                "TrainedScoreAnswer",
                "TrainedPredicateAnswer",
                "EmbeddingChoiceAnswer",
                "EmbeddingMultiChoiceAnswer",
            ],
        )

    def test_pinned_embedding_identity_is_representable_in_created_config(self):
        schemas = join_public_openapi.join_antfly_spec()["components"]["schemas"]
        pin = "0123456789abcdef" * 4
        request = schemas["AntflyEmbedderConfig"]
        response = schemas["CreatedProviderConfig"]
        self.assertEqual(
            request["properties"]["model_identity"]["pattern"],
            response["properties"]["model_identity"]["pattern"],
        )
        Draft4Validator(response).validate(
            {
                "provider": "antfly",
                "model": "google/embeddinggemma-2",
                "model_identity": pin,
            }
        )
        with self.assertRaises(ValidationError):
            Draft4Validator(response).validate(
                {"provider": "antfly", "model_identity": "unversioned-model"}
            )

    def test_joined_relational_query_preserves_optional_zero_epoch(self):
        # Exercise the authoritative metadata input and join pipeline, not a
        # manually modified generated root spec that make generate overwrites.
        joined = join_public_openapi.join_antfly_spec()
        request = joined["components"]["schemas"]["RelationalRowQueryRequest"]
        epoch = request["properties"]["schema_version"]
        self.assertIs(epoch["x-go-type-skip-optional-pointer"], False)
        self.assertNotIn("schema_version", request.get("required", []))
        self.assertLessEqual(epoch.get("minimum", 0), 0)
        mutation = joined["components"]["schemas"]["RelationalRowMutationRequest"]
        self.assertIn("schema_version", mutation["required"])
        self.assertLessEqual(
            mutation["properties"]["schema_version"].get("minimum", 0), 0
        )

    def test_vendored_exa_inline_schemas_generate_named_types(self):
        root = Path(__file__).resolve().parent.parent
        spec = root / "zig/specs/exa-openapi.yaml"
        original = spec.read_bytes()
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "exa.json"
            yaml_to_json.main(
                [
                    str(spec),
                    str(output),
                    "--schema-alias",
                    "SearchRequest=/paths/~1search/post/requestBody/content/application~1json/schema",
                    "--schema-alias",
                    "SearchResponse=/components/responses/SearchResponse/content/application~1json/schema",
                ]
            )
            document = json.loads(output.read_text())
            schemas = document["components"]["schemas"]
            self.assertEqual(
                schemas["SearchRequest"],
                document["paths"]["/search"]["post"]["requestBody"]["content"][
                    "application/json"
                ]["schema"],
            )
            self.assertEqual(
                schemas["SearchResponse"],
                document["components"]["responses"]["SearchResponse"]["content"][
                    "application/json"
                ]["schema"],
            )
            self.assertEqual(spec.read_bytes(), original)

    def test_vendored_tavily_inline_schemas_generate_named_types(self):
        root = Path(__file__).resolve().parent.parent
        spec = root / "zig/specs/tavily-openapi.json"
        original = spec.read_bytes()
        request_pointer = (
            "/paths/~1search/post/requestBody/content/application~1json/schema"
        )
        result_pointer = "/paths/~1search/post/responses/200/content/application~1json/schema/properties/results/items"
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "tavily.json"
            yaml_to_json.main(
                [
                    str(spec),
                    str(output),
                    "--schema-alias",
                    "SearchRequest=" + request_pointer,
                    "--schema-alias",
                    "SearchResult=" + result_pointer,
                ]
            )
            document = json.loads(output.read_text())
            search = document["paths"]["/search"]["post"]
            self.assertEqual(
                document["components"]["schemas"]["SearchRequest"],
                search["requestBody"]["content"]["application/json"]["schema"],
            )
            self.assertEqual(
                document["components"]["schemas"]["SearchResult"],
                search["responses"]["200"]["content"]["application/json"]["schema"][
                    "properties"
                ]["results"]["items"],
            )
            self.assertEqual(spec.read_bytes(), original)

    def test_schema_alias_rejects_missing_targets_and_component_collisions(self):
        root = Path(__file__).resolve().parent.parent
        with tempfile.TemporaryDirectory() as tmp:
            for alias in (
                "SearchRequest=/missing/schema",
                "CommonRequest=/components/schemas/ContentsRequest",
            ):
                with self.subTest(alias=alias), self.assertRaises(SystemExit):
                    yaml_to_json.main(
                        [
                            str(root / "zig/specs/exa-openapi.yaml"),
                            str(Path(tmp) / "exa.json"),
                            "--schema-alias",
                            alias,
                        ]
                    )

    def test_openrouter_generator_schema_matches_single_model_runtime(self):
        root = Path(__file__).resolve().parent.parent
        source = load_yaml(root / "specs/openapi/shared/generating.yaml")["components"][
            "schemas"
        ]
        public = load_yaml(root / "openapi.yaml")["components"]["schemas"]
        for schemas in (source, public):
            with self.subTest(source=schemas is source):
                schema = schemas["OpenRouterGeneratorConfig"]
                validator = Draft4Validator(
                    {
                        "$ref": "#/components/schemas/GeneratorConfig",
                        "components": {"schemas": schemas},
                    }
                )
                self.assertTrue(
                    validator.is_valid(
                        {
                            "provider": "openrouter",
                            "model": "openai/gpt-4.1",
                            "url": "https://gateway.example/v1",
                            "api_key": "${secret:custom.openrouter}",
                        }
                    )
                )
                self.assertFalse(
                    validator.is_valid(
                        {"provider": "openrouter", "models": ["openai/gpt-4.1"]}
                    )
                )
                self.assertFalse(
                    Draft4Validator(schema).is_valid(
                        {"provider": "openai", "model": "gpt-4.1"}
                    )
                )
                self.assertNotIn("models", schema["properties"])
                self.assertIn("openrouter", schemas["GeneratorProvider"]["enum"])
                self.assertIn(
                    {"$ref": "#/components/schemas/OpenRouterGeneratorConfig"},
                    schemas["GeneratorConfig"]["allOf"][0]["oneOf"],
                )

    def test_openrouter_is_accepted_by_index_embedder_schema(self):
        root = Path(__file__).resolve().parent.parent
        for path in ("specs/openapi/antfly/embeddings.yaml", "openapi.yaml"):
            with self.subTest(path=path):
                schemas = load_yaml(root / path)["components"]["schemas"]
                validator = Draft4Validator(
                    {
                        "$ref": "#/components/schemas/IndexEmbedderConfig",
                        "components": {"schemas": schemas},
                    }
                )
                config = {
                    "provider": "openrouter",
                    "model": "openai/text-embedding-3-small",
                    "url": "https://gateway.example/api/v1",
                    "dimensions": 3,
                }
                self.assertTrue(validator.is_valid(config))
                del config["model"]
                self.assertFalse(validator.is_valid(config))
                self.assertEqual(
                    schemas["IndexEmbedderConfig"]["discriminator"]["mapping"][
                        "openrouter"
                    ],
                    "#/components/schemas/OpenRouterEmbedderConfig",
                )

    def test_trustedrouter_is_accepted_by_generator_and_index_embedder_schemas(self):
        root = Path(__file__).resolve().parent.parent
        generating = "specs/openapi/shared/generating.yaml"
        embeddings = "specs/openapi/antfly/embeddings.yaml"
        for path, union, model in (
            (generating, "GeneratorConfig", "deepseek/deepseek-v4-flash"),
            ("openapi.yaml", "GeneratorConfig", "deepseek/deepseek-v4-flash"),
            (embeddings, "IndexEmbedderConfig", "openai/text-embedding-3-small"),
            ("openapi.yaml", "IndexEmbedderConfig", "openai/text-embedding-3-small"),
        ):
            with self.subTest(path=path, union=union):
                schemas = load_yaml(root / path)["components"]["schemas"]
                validator = Draft4Validator(
                    {
                        "$ref": f"#/components/schemas/{union}",
                        "components": {"schemas": schemas},
                    }
                )
                config = {
                    "provider": "trustedrouter",
                    "model": model,
                    "api_key": "${secret:trustedrouter.api_key}",
                }
                self.assertTrue(validator.is_valid(config))
                del config["model"]
                self.assertFalse(validator.is_valid(config))

    def test_relative_build_outputs_and_comparison(self):
        scripts = Path(__file__).resolve().parent
        for script, mode in (
            ("join_openapi.py", ["--joined-only"]),
            ("join_public_openapi.py", []),
        ):
            with self.subTest(script=script), tempfile.TemporaryDirectory() as tmp:
                cwd = Path(tmp)
                (cwd / "cache").mkdir()
                output = "cache/openapi.yaml"
                depfile = "cache/openapi.d"

                def run(args):
                    result = subprocess.run(
                        [sys.executable, str(scripts / script), *args],
                        cwd=cwd,
                        capture_output=True,
                        text=True,
                        check=False,
                    )
                    self.assertEqual(
                        result.returncode, 0, result.stdout + result.stderr
                    )

                run([*mode, "--depfile", depfile, output])
                self.assertIn("openapi:", (cwd / output).read_text())
                self.assertIn("/specs/openapi/", (cwd / depfile).read_text())
                if not mode:
                    run(["--compare", "--depfile", depfile, output])

    def test_build_outputs_resolve_from_cwd(self):
        for module, prefix in (
            (join_openapi, ["--joined-only"]),
            (join_public_openapi, []),
            (join_public_openapi, ["--compare"]),
        ):
            for output in (".zig-cache/tmp/spec.yaml", "/tmp/absolute-spec.yaml"):
                with self.subTest(module=module.__name__, output=output):
                    with patch.object(module, "generate", return_value=0) as generate:
                        with patch.object(
                            module, "record_dependencies", return_value=nullcontext()
                        ):
                            self.assertEqual(
                                module.main(["--depfile", "build.d", *prefix, output]),
                                0,
                            )
                    generate.assert_called_once_with(
                        [*prefix, str(Path(output).resolve())]
                    )

    def test_interactive_paths_retain_repository_defaults(self):
        for module in (join_openapi, join_public_openapi):
            with patch.object(module, "generate", return_value=0) as generate:
                module.main(["openapi.yaml"])
            generate.assert_called_once_with(["openapi.yaml"])


if __name__ == "__main__":
    unittest.main()
