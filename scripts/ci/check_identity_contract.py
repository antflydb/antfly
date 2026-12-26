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

"""Check the protected API schema and the wire shapes used by the issuer."""

from pathlib import Path

import yaml
from jsonschema import Draft202012Validator
from openapi_spec_validator import validate

path = (
    Path(__file__).resolve().parents[2] / "docs/design/enterprise-identity.openapi.yaml"
)
spec = yaml.safe_load(path.read_text())
validate(spec)
prefix = "/identity/v1/directories/{directory}/"


def contract(body):
    schema = body["content"]["application/json"]["schema"]
    return Draft202012Validator({**schema, "components": spec["components"]})


write = contract(spec["paths"][prefix + "credentials"]["put"]["requestBody"])
entry = {"key": "device:" + "a" * 64, "expected_version": "b" * 32}
guard = {
    "id": "c" * 32,
    "credential_generation": "4",
    "authorization_revision": "6",
}
write.validate({"entries": [entry]})
write.validate({"entries": [entry], "account": guard})
write.validate(
    {
        "entries": [
            {"key": "scope:" + "0" * 64, "expected_version": "b" * 32, "observe": True}
        ],
        "account": guard,
    }
)
write.validate({"collect": True})
assert not write.is_valid({"collect": True, "account": guard})
for key in guard:
    partial = guard.copy()
    del partial[key]
    assert not write.is_valid({"entries": [entry], "account": partial})

cleanup = contract(spec["paths"][prefix + "maintenance"]["post"]["responses"]["200"])
for count in (0, 8, 64, 72):
    cleanup.validate({"processed": count, "more": True})
assert not cleanup.is_valid({"processed": 73, "more": True})
