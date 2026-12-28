# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0

"""One HTTP exchange with a bounded, decoded response for generated clients."""

from __future__ import annotations

from typing import Any

import httpx


def _response(source: httpx.Response, body: bytearray) -> httpx.Response:
    # iter_bytes already decoded content encodings. Constructing a response
    # with the original encoding header would try to decompress it twice.
    headers = httpx.Headers(source.headers)
    headers.pop("content-encoding", None)
    headers.pop("content-length", None)
    return httpx.Response(source.status_code, headers=headers, content=bytes(body), request=source.request)


def bounded_request(client: httpx.Client, operation: str, limit: int, **kwargs: Any) -> httpx.Response:
    kwargs["follow_redirects"] = False
    with client.stream(**kwargs) as response:
        body = bytearray()
        # Check each decoded chunk as it arrives. Rechunking can wait for
        # more input even after the first byte over the limit has arrived.
        for chunk in response.iter_bytes():
            if len(body) + len(chunk) > limit:
                raise ValueError(f"{operation} response exceeds {limit >> 20} MiB")
            body.extend(chunk)
        return _response(response, body)


async def bounded_request_async(client: httpx.AsyncClient, operation: str, limit: int, **kwargs: Any) -> httpx.Response:
    kwargs["follow_redirects"] = False
    async with client.stream(**kwargs) as response:
        body = bytearray()
        async for chunk in response.aiter_bytes():
            if len(body) + len(chunk) > limit:
                raise ValueError(f"{operation} response exceeds {limit >> 20} MiB")
            body.extend(chunk)
        return _response(response, body)
