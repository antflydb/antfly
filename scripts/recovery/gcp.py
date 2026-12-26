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

"""Read-only Google Cloud metadata and pinned object downloads."""

import http.client
import json
import subprocess
import time
from contextlib import contextmanager
from urllib.parse import urlencode

from .authority import inventory_call
from .evidence import VerificationError, remaining_seconds, unique_fields
from .generations import current_generations
from .retirement_targets import NUMBER


def pages(get, path, **params):
    tokens = set()
    while True:
        page = get(path, params)
        # All bucket and object scans request exactly these two fields.
        # An empty page is valid, but an error, grouped prefix or unknown
        # continuation cannot establish the absence of retained generations.
        if not isinstance(page, dict) or page.keys() - {"items", "nextPageToken"}:
            raise ValueError("invalid GCS inventory page")
        items = page.get("items", [])
        if not isinstance(items, list) or any(
            not isinstance(row, dict) for row in items
        ):
            raise ValueError("invalid GCS inventory page")
        yield from items
        if "nextPageToken" not in page:
            return
        token = page["nextPageToken"]
        if not isinstance(token, str) or not token or token in tokens:
            raise ValueError("invalid GCS continuation token")
        tokens.add(token)
        params["pageToken"] = token


def access_token(*, timeout=60):
    result = subprocess.run(
        ["gcloud", "auth", "application-default", "print-access-token"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=timeout,
        check=False,
        text=True,
    )
    token = result.stdout.strip()
    if result.returncode or not token or any(c.isspace() for c in token):
        raise ValueError("could not acquire a Google application-default access token")

    return token


@contextmanager
def response(token, path, params, *, media=False, compute=False, timeout):
    host = "compute.googleapis.com" if compute else "storage.googleapis.com"
    connection = http.client.HTTPSConnection(host, timeout=timeout)
    headers = {"Authorization": f"Bearer {token}"}
    if media:
        headers["Accept-Encoding"] = "gzip"
    try:
        connection.request("GET", f"{path}?{urlencode(params)}", headers=headers)
        response = connection.getresponse()
        if response.status != 200:
            raise ValueError(f"{host} request failed with HTTP {response.status}")
        if media:
            # All recovery readers request the complete pinned generation.
            # Some endpoints omit revision headers. When supplied, they must
            # agree with the preconditions before any bytes reach staging.
            if (
                response.getheader("Content-Range") is not None
                or response.getheader("x-goog-generation")
                not in (None, params["ifGenerationMatch"])
                or response.getheader("x-goog-metageneration")
                not in (None, params["ifMetagenerationMatch"])
            ):
                raise VerificationError("GCS media differs from the pinned revision")
        yield response
    finally:
        connection.close()


def metadata_client(token, *, compute):
    def get(path, params, *, timeout):
        deadline = time.monotonic() + timeout
        with response(token, path, params, compute=compute, timeout=timeout) as stream:
            limit = 16 * 1024 * 1024
            # read1() can return EOF on a truncated fixed-length response.
            # Even a parseable JSON prefix must not serve as KMS evidence.
            length = stream.getheader("Content-Length")
            if stream.getheader("Content-Range") is not None or (
                length is not None
                and (
                    stream.getheader("Transfer-Encoding") is not None
                    or not NUMBER.fullmatch(length)
                    or int(length) > limit
                )
            ):
                raise ValueError("invalid Google Cloud metadata framing")
            body = bytearray()
            while True:
                remaining_seconds(deadline)
                chunk = stream.read1(min(1024 * 1024, limit + 1 - len(body)))
                if not chunk:
                    break
                body.extend(chunk)
                if len(body) > limit:
                    raise ValueError("Google Cloud inventory page exceeds limit")
            if length is not None and len(body) != int(length):
                raise ValueError("incomplete Google Cloud metadata response")
        payload = json.loads(body, object_pairs_hook=unique_fields)
        if not isinstance(payload, dict) or "error" in payload:
            raise ValueError("invalid Google Cloud metadata response")
        remaining_seconds(deadline)
        return payload

    return get


class GoogleReader:
    """Share one credential and monotonic deadline across an entire audit."""

    def __init__(self, deadline, *, sources=(), compute=False):
        self.deadline = deadline
        self.sources = tuple(sources)
        self.compute = compute
        with inventory_call(self.sources):
            self._token = access_token(timeout=min(60, remaining_seconds(deadline)))
        remaining_seconds(deadline)
        self._get = metadata_client(self._token, compute=compute)

    def remaining(self):
        if not current_generations(self.sources):
            raise VerificationError("inventory changed during audit")
        return remaining_seconds(self.deadline)

    def get(self, path, params):
        with inventory_call(self.sources):
            result = self._get(
                path, params, timeout=min(30, remaining_seconds(self.deadline))
            )
        remaining_seconds(self.deadline)
        return result

    def media(self, path, params):
        if self.compute:
            raise VerificationError("object downloads require a storage reader")
        if (
            params.get("alt") != "media"
            or not NUMBER.fullmatch(params.get("generation", ""))
            or params["generation"] != params.get("ifGenerationMatch")
            or not NUMBER.fullmatch(params.get("ifMetagenerationMatch", ""))
        ):
            raise VerificationError(
                "GCS media requires a pinned generation and metageneration"
            )
        return self._media(path, dict(params))

    @contextmanager
    def _media(self, path, params):
        # Readers enforce the deadline per chunk. Recheck the mounted inputs
        # at stream boundaries, including after a failed read or close.
        with inventory_call(self.sources):
            with response(
                self._token,
                path,
                params,
                media=True,
                timeout=remaining_seconds(self.deadline),
            ) as stream:
                self.remaining()
                yield stream
        remaining_seconds(self.deadline)
