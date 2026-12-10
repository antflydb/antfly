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

from __future__ import annotations

import argparse
import copy
import importlib.util
import sys
from pathlib import Path

import yaml
from openapi_inputs import load_yaml, record_dependencies
from openapi_spec_validator import validate_spec
from public_openapi_overlays import add_unified_auth_responses

ROOT = Path(__file__).resolve().parent.parent
JOIN_OPENAPI = ROOT / "scripts/join_openapi.py"
INFERENCE_SPEC = ROOT / "specs/openapi/inference/api.yaml"
GATEWAY_SPEC = ROOT / "specs/openapi/inference/gateway.yaml"
EXTENSIONS_SPEC = ROOT / "specs/openapi/extensions/api.yaml"
MEMORY_SPEC = ROOT / "specs/openapi/memory/api.yaml"
CHANGEFEED_SPEC = ROOT / "specs/openapi/antfly/changefeeds.yaml"
OUTPUT = ROOT / "openapi.yaml"


class Dumper(yaml.SafeDumper):
    def increase_indent(self, flow=False, indentless=False):
        return super().increase_indent(flow, False)

    def write_folded(self, text):
        # YAML preserves breaks in more-indented lines. PyYAML wrapping one
        # can therefore change a code example, including its string literals.
        if any(
            line.startswith(" ") and len(line) + (self.indent or 0) > self.best_width
            for line in text.splitlines()
        ):
            return self.write_literal(text)
        return super().write_folded(text)

    def ignore_aliases(self, data):
        return True


def represent_str(dumper: yaml.Dumper, value: str):
    if "\n" in value:
        return dumper.represent_scalar("tag:yaml.org,2002:str", value, style=">")
    return dumper.represent_scalar("tag:yaml.org,2002:str", value)


Dumper.add_representer(str, represent_str)


def load_join_openapi():
    spec = importlib.util.spec_from_file_location("antfly_join_openapi", JOIN_OPENAPI)
    if spec is None or spec.loader is None:
        raise RuntimeError(f"unable to load OpenAPI joiner at {JOIN_OPENAPI}")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def join_antfly_spec() -> dict:
    module = load_join_openapi()
    joiner = module.load_shared_joiner()
    module.configure_for_repo_contracts(joiner)
    metadata = joiner.load_yaml(joiner.METADATA_SPEC)
    usermgr = joiner.load_yaml(joiner.USERMGR_SPEC)
    module.push_root_security_to_operations(metadata)
    module.push_root_security_to_operations(usermgr)
    joined = joiner.bundle_joined_spec(joiner.join_specs(metadata, usermgr))
    module.add_redocly_tag_groups(joined)
    return joined


def prefixed_path(prefix: str, path: str) -> str:
    return f"{prefix.rstrip('/')}/{path.lstrip('/')}"


def inference_public_path(path: str) -> str:
    if path.startswith("/ml/v1/"):
        return path
    if path == "/predict":
        return prefixed_path("/ml/v1", path)
    if path == "/predictors":
        return prefixed_path("/ml/v1", "/models")
    return prefixed_path("/ai/v1", path)


def extension_public_path(path: str) -> str:
    return path


def antfly_public_path(path: str) -> str:
    if path.startswith("/auth/v1/"):
        return path
    return prefixed_path("/db/v1", path)


def merge_component_sections(base: dict, extra: dict) -> dict:
    merged = copy.deepcopy(base)
    for section, section_map in extra.items():
        if not isinstance(section_map, dict):
            if section not in merged:
                merged[section] = copy.deepcopy(section_map)
            elif merged[section] != section_map:
                raise RuntimeError(f"components/{section} conflict")
            continue
        target = merged.setdefault(section, {})
        for name, value in section_map.items():
            if name in target and target[name] != value:
                raise RuntimeError(f"components/{section}/{name} conflict")
            target[name] = copy.deepcopy(value)
    return merged


def walk_refs(value: object, rename_schema) -> object:
    if isinstance(value, dict):
        out = {}
        for key, child in value.items():
            if key == "$ref" and isinstance(child, str):
                prefix = "#/components/schemas/"
                shared_generating_prefix = (
                    "../shared/generating.yaml#/components/schemas/"
                )
                ai_extraction_prefix = "../ai/extraction.yaml#/components/schemas/"
                if child.startswith(prefix):
                    out[key] = prefix + rename_schema(child[len(prefix) :])
                elif child.startswith(shared_generating_prefix):
                    out[key] = prefix + child[len(shared_generating_prefix) :]
                elif child.startswith("./config.yaml#/"):
                    out[key] = (
                        "specs/openapi/inference/config.yaml#/"
                        + child.split("#/", 1)[1]
                    )
                elif child.startswith(ai_extraction_prefix):
                    out[key] = (
                        "specs/openapi/ai/extraction.yaml#/components/schemas/"
                        + child[len(ai_extraction_prefix) :]
                    )
                elif child.startswith("../ai/decision.yaml#/components/schemas/"):
                    out[key] = (
                        "specs/openapi/ai/decision.yaml#/components/schemas/"
                        + child.rsplit("/", 1)[-1]
                    )
                else:
                    out[key] = child
                continue
            if key == "mapping" and isinstance(child, dict):
                out[key] = {
                    mapping_key: (
                        "#/components/schemas/"
                        + rename_schema(mapping_value.rsplit("/", 1)[-1])
                        if isinstance(mapping_value, str)
                        and mapping_value.startswith("#/components/schemas/")
                        else walk_refs(mapping_value, rename_schema)
                    )
                    for mapping_key, mapping_value in child.items()
                }
                continue
            out[key] = walk_refs(child, rename_schema)
        return out
    if isinstance(value, list):
        return [walk_refs(child, rename_schema) for child in value]
    return value


def inference_schema_name(name: str) -> str:
    return f"Inference{name}"


PUBLIC_INFERENCE_SCHEMA_ROOTS = {
    "Config",
    "ContentPart",
    "ImageURL",
    "ImageURLContentPart",
    "MediaContentPart",
    "TextContentPart",
}


def collect_local_schema_refs(value: object) -> set[str]:
    refs: set[str] = set()
    prefix = "#/components/schemas/"

    if isinstance(value, dict):
        for key, child in value.items():
            if key == "$ref" and isinstance(child, str) and child.startswith(prefix):
                refs.add(child[len(prefix) :])
                continue
            refs.update(collect_local_schema_refs(child))
    elif isinstance(value, list):
        for child in value:
            refs.update(collect_local_schema_refs(child))

    return refs


def referenced_inference_schema_names(inference: dict) -> set[str]:
    components = inference.get("components", {})
    schemas = components.get("schemas", {})
    if not isinstance(schemas, dict):
        return set()

    # Response/request-body/parameter components are public roots just like
    # paths. A schema referenced only through a reusable response must still be
    # copied into the joined contract before refs are namespaced.
    component_roots = {
        name: value for name, value in components.items() if name != "schemas"
    }
    seen: set[str] = set()
    pending = list(
        collect_local_schema_refs(inference.get("paths", {}))
        | collect_local_schema_refs(component_roots)
        | PUBLIC_INFERENCE_SCHEMA_ROOTS
    )
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)

        schema = schemas.get(name)
        if schema is None:
            continue
        for child in collect_local_schema_refs(schema):
            if child not in seen:
                pending.append(child)

    return seen


def merge_components(
    antfly: dict, inference: dict, inference_schema_names: set[str]
) -> dict:
    merged = copy.deepcopy(antfly.get("components", {}))
    inference_components = copy.deepcopy(inference.get("components", {}))

    inference_schemas = inference_components.pop("schemas", {})
    schemas = merged.setdefault("schemas", {})
    for name, schema in inference_schemas.items():
        if name not in inference_schema_names:
            continue
        schemas[inference_schema_name(name)] = walk_refs(schema, inference_schema_name)

    for section, section_map in inference_components.items():
        if not isinstance(section_map, dict):
            if section not in merged:
                merged[section] = copy.deepcopy(section_map)
            elif merged[section] != section_map:
                raise RuntimeError(f"components/{section} conflict")
            continue
        target = merged.setdefault(section, {})
        for name, value in section_map.items():
            if name in target and target[name] != value:
                raise RuntimeError(f"components/{section}/{name} conflict")
            target[name] = walk_refs(value, inference_schema_name)

    return merged


def join_specs() -> dict:
    antfly = join_antfly_spec()
    inference = load_yaml(INFERENCE_SPEC)
    gateway = load_yaml(GATEWAY_SPEC)
    inference["paths"].update(gateway.get("paths", {}))
    inference["components"] = merge_component_sections(
        inference.get("components", {}), gateway.get("components", {})
    )
    extensions = load_yaml(EXTENSIONS_SPEC)
    memory = load_yaml(MEMORY_SPEC)
    changefeeds = load_yaml(CHANGEFEED_SPEC)
    # Vendor adapters preserve actual usage when available. The native runtime
    # keeps its own stronger usage contract; the public gateway may omit it.
    for name in (
        "RerankResponse",
        "TranscribeResponse",
        "DictateResponse",
        "ReadResponse",
        "EmbedResponse",
        "GenerateResponse",
    ):
        schema = inference.get("components", {}).get("schemas", {}).get(name, {})
        if "required" in schema:
            schema["required"] = [
                field for field in schema["required"] if field != "usage"
            ]
    inference_schema_names = referenced_inference_schema_names(inference)

    paths = {}
    for path, item in antfly.get("paths", {}).items():
        paths[antfly_public_path(path)] = copy.deepcopy(item)
    for path, item in inference.get("paths", {}).items():
        # walk_refs namespaces the schemas into the joined document; the
        # overlay then documents the unified server's auth middleware, which
        # the standalone inference contract intentionally omits.
        paths[inference_public_path(path)] = add_unified_auth_responses(
            walk_refs(item, inference_schema_name),
            error_schema_ref="#/components/schemas/InferenceError",
        )
    for path, item in extensions.get("paths", {}).items():
        paths[extension_public_path(path)] = copy.deepcopy(item)
    for spec in (memory, changefeeds):
        for path, item in spec.get("paths", {}).items():
            if path in paths:
                raise RuntimeError(f"duplicate public path: {path}")
            paths[path] = copy.deepcopy(item)

    tags = []
    seen_tags = set()
    for item in (
        antfly.get("tags", [])
        + inference.get("tags", [])
        + extensions.get("tags", [])
        + memory.get("tags", [])
        + changefeeds.get("tags", [])
    ):
        name = item.get("name") if isinstance(item, dict) else None
        if not name or name in seen_tags:
            continue
        seen_tags.add(name)
        tags.append(copy.deepcopy(item))

    joined = {
        "openapi": "3.0.3",
        "info": {
            "title": "Antfly Public API",
            "version": antfly.get("info", {}).get("version", "0.1.0"),
            "description": (
                "Joined public contract for the Antfly server. Antfly APIs are served under "
                "`/db/v1`, auth APIs under `/auth/v1`, inference APIs under `/ai/v1`, "
                "ML prediction APIs under `/ml/v1`, and extension lifecycle APIs under "
                "`/extensions/v1`."
            ),
        },
        "servers": [{"url": "/"}],
        "tags": tags,
        "security": copy.deepcopy(antfly.get("security", [])),
        "paths": paths,
        "components": merge_component_sections(
            merge_components(antfly, inference, inference_schema_names),
            merge_component_sections(
                extensions.get("components", {}),
                merge_component_sections(
                    memory.get("components", {}), changefeeds.get("components", {})
                ),
            ),
        ),
        "x-tagGroups": [
            {
                "name": "Antfly",
                "tags": [
                    "cluster_management",
                    "table_management",
                    "data_operations",
                    "query_operations",
                    "index_management",
                    "changefeeds",
                ],
            },
            {
                "name": "Auth",
                "tags": ["User", "Permission", "ApiKey", "RowFilter"],
            },
            {
                "name": "Inference",
                "tags": [
                    tag.get("name")
                    for tag in inference.get("tags", [])
                    if isinstance(tag, dict) and tag.get("name")
                ],
            },
            {
                "name": "Extensions",
                "tags": [
                    tag.get("name")
                    for tag in extensions.get("tags", [])
                    if isinstance(tag, dict) and tag.get("name")
                ],
            },
        ],
    }
    joiner = load_join_openapi().load_shared_joiner()
    return joiner.bundle_joined_spec(joined)


def dump_yaml(data: dict, output: Path) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    with output.open("w", encoding="utf-8") as fh:
        yaml.dump(
            data, fh, Dumper=Dumper, sort_keys=False, allow_unicode=True, width=100
        )


def generate(argv: list[str]) -> int:
    spec = join_specs()
    if argv and argv[0] == "--compare":
        target = ROOT / (argv[1] if len(argv) > 1 else "openapi.yaml")
        current = load_yaml(target)
        if current != spec:
            print(f"{target} differs from joined public OpenAPI contract")
            return 1
        print(f"{target} is current")
        return 0

    output = ROOT / argv[0] if argv else OUTPUT
    dump_yaml(spec, output)
    validate_spec(spec, base_uri=output.resolve().as_uri())
    print(f"wrote {output}")
    return 0


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(add_help=False)
    parser.add_argument("--depfile", type=Path)
    parser.add_argument(
        "--output", type=Path, help="Output path relative to the working directory"
    )
    options, args = parser.parse_known_args(argv)
    if options.output is not None:
        args.append(str(options.output.resolve()))
    if options.depfile is not None:
        target_index = 1 if args[:1] == ["--compare"] else 0
        if len(args) > target_index and not args[target_index].startswith("--"):
            args[target_index] = str(Path(args[target_index]).resolve())
    with record_dependencies(options.depfile):
        return generate(args)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
