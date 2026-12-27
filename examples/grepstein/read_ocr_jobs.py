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

"""Read pinned OCR pages using a bounded window of durable Antfly jobs."""

import argparse
import base64
import hashlib
import io
import json
import os
import re
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

from check_ocr_pilot import audit

MAX_IMAGE = 8 << 20
MAX_RESPONSE = 16 << 20


class CancellationUnconfirmed(RuntimeError):
    """The operator must check the server for a potentially running job."""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def transport(url, token):
    parsed = urlsplit(url)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.query
        or parsed.fragment
        or not parsed.path.endswith("/read/jobs")
    ):
        raise ValueError("expected HTTPS /read/jobs without credentials or query")

    def call(path, body=None, timeout=30):
        req = Request(
            url + path,
            None if body is None else json.dumps(body).encode(),
            {
                "Content-Type": "application/json",
                "X-Antfly-Inference-Timeout-Ms": str(max(1, int(timeout * 1000))),
            },
        )
        if token:
            req.add_header("Authorization", "Bearer " + token)
        with build_opener(NoRedirect).open(req, timeout=timeout) as res:
            raw = res.read(MAX_RESPONSE + 1)
            if len(raw) > MAX_RESPONSE:
                raise ValueError("oversized response")
            return json.loads(raw)

    return call


def read_job(call, request, stop, timeout):
    """Never replay an ambiguous POST. Cancel unfinished owned jobs on exit."""
    if stop.is_set():
        raise InterruptedError
    deadline = time.monotonic() + timeout
    status = call(
        "",
        {"request": request, "retention_seconds": timeout + 60},
        timeout=min(30, timeout),
    )
    job = status.get("id")
    if (
        status.get("operation") != "read"
        or not isinstance(job, str)
        or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", job)
    ):
        raise ValueError("invalid read job id")
    path = "/" + job
    terminal = False
    try:
        while True:
            if status.get("id") != job or status.get("operation") != "read":
                raise ValueError("unexpected job identity")
            state = status.get("state")
            terminal = state in ("failed", "cancelled", "succeeded")
            if state == "failed" and status.get("error") in (
                "ReadOutputTruncated",
                "DocumentUnresolved",
            ):
                return {"failed_job": job, "error": status["error"]}
            if terminal and state != "succeeded":
                raise RuntimeError(f"read job {job} {state}")
            if stop.is_set():
                raise InterruptedError
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError(f"read job {job} exceeded deadline")
            if terminal:
                response = call(path + "/result", timeout=min(30, left))
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"result deadline exceeded for read job {job}")
                return response
            if state not in ("queued", "running"):
                raise ValueError("unknown job state")
            if stop.wait(min(1, left)):
                raise InterruptedError
            left = deadline - time.monotonic()
            if left <= 0:
                raise TimeoutError(f"read job {job} exceeded deadline")
            status = call(path, timeout=min(30, left))
    finally:
        if not terminal:
            try:
                final = call(path + "/cancel", {}, timeout=5)
                if (
                    final.get("id") != job
                    or final.get("operation") != "read"
                    or final.get("state") not in ("cancelled", "failed", "succeeded")
                ):
                    raise ValueError("cancellation did not reach a terminal state")
            except Exception as exc:
                raise CancellationUnconfirmed(
                    f"check cancellation of read job {job}"
                ) from exc


def run_window(items, workers, process):
    """Only active jobs own input or output buffers. Do not queue the corpus."""
    if workers not in (1, 2):
        raise ValueError("choose one or two active jobs")
    stop = threading.Event()
    it = iter(enumerate(items))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        active = set()
        try:
            while True:
                while len(active) < workers:
                    pair = next(it, None)
                    if pair is None:
                        break
                    active.add(pool.submit(process, *pair, stop))
                if not active:
                    return
                done, _ = wait(active, return_when=FIRST_COMPLETED)
                for future in done:
                    future.result()
                    active.remove(future)
        finally:
            stop.set()
            # Drain outstanding work and surface failed cancellations even if
            # a different worker or an interrupt caused the shutdown.
            uncertain = []
            for future in active:
                failure = future.exception()
                if isinstance(failure, CancellationUnconfirmed):
                    uncertain.append(str(failure))
            if uncertain:
                raise CancellationUnconfirmed(", ".join(uncertain))


def load_png(image):
    with image.open("rb") as f:
        data = f.read(MAX_IMAGE + 1)
    if len(data) > MAX_IMAGE or not data.startswith(b"\x89PNG\r\n\x1a\n"):
        raise ValueError("expected PNG no larger than 8 MiB")
    return data


def regions(data, plan):
    """Validate all boxes against a single pinned page before submitting work."""
    from PIL import Image

    if (
        not isinstance(plan, dict)
        or set(plan) != {"sha256", "regions"}
        or plan["sha256"] != hashlib.sha256(data).hexdigest()
    ):
        raise ValueError("expected exact source digest")
    boxes = plan["regions"]
    if not isinstance(boxes, list) or not 1 <= len(boxes) <= 8:
        raise ValueError("expected one to eight regions")
    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        if image.width * image.height > 16_000_000 or image.is_animated:
            raise ValueError("expected one page up to 16 MP")
        for box in boxes:
            if (
                not isinstance(box, list)
                or len(box) != 5
                or not all(type(n) is int for n in box)
            ):
                raise ValueError("expected integer pixel bounds and clockwise rotation")
            lft, top, right, bottom, turn = box
            if not (
                0 <= lft < right <= image.width
                and 0 <= top < bottom <= image.height
                and turn in (0, 90, 180, 270)
            ):
                raise ValueError("invalid bounds or rotation")
        image.load()
        for *bounds, turn in boxes:
            with image.crop(bounds) as crop, io.BytesIO() as out:
                crop.info.clear()
                with crop.rotate(-turn, expand=True) as rotated:
                    rotated.save(out, format="PNG")
                if out.tell() > MAX_IMAGE:
                    raise ValueError("crop exceeds 8 MiB")
                yield out.getvalue()


def read_page(call, model, tokens, data, timeout, stop):
    digest = hashlib.sha256(data).hexdigest()
    body = {
        "model": model,
        "max_tokens": tokens,
        "images": [
            {"url": "data:image/png;base64," + base64.b64encode(data).decode("ascii")}
        ],
    }
    response = read_job(call, body, stop, timeout)
    if response.get("failed_job") and response.get("error"):
        return {
            "image_sha256": digest,
            "findings": [{"position": 0, "reason": response["error"]}],
            "response": response,
        }
    if (
        response.get("model") != model.removeprefix("local/")
        or len(response.get("data", [])) != 1
    ):
        raise ValueError("unexpected model or page count")
    doc = response.get("document")
    sources = doc.get("sources") if isinstance(doc, dict) else None
    item = response["data"][0]
    if (
        not isinstance(sources, list)
        or len(sources) != 1
        or not isinstance(sources[0], dict)
        or sources[0].get("sha256") != digest
        or sources[0].get("id") != "image-0"
        or sources[0].get("page_count") != 1
        or not isinstance(item, dict)
        or item.get("source_id") != "image-0"
        or item.get("number") != 1
    ):
        raise ValueError("read result does not match submitted page")
    findings = list(audit(response))
    if not findings and doc.get("status") != "complete":
        findings.append({"position": 0, "reason": "incomplete document"})
    return {"image_sha256": digest, "findings": findings, "response": response}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs-url", required=True)
    parser.add_argument("--model", required=True)
    parser.add_argument(
        "--regions", type=Path, help="reviewed crop plan for one source PNG"
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--workers", choices=(1, 2), type=int, default=2)
    parser.add_argument("--timeout", type=int, default=600)
    parser.add_argument("--max-tokens", type=int, default=8192)
    parser.add_argument("pages", type=Path, nargs="+")
    args = parser.parse_args()
    if not 1 <= args.max_tokens <= 8192 or not 1 <= args.timeout <= 1800:
        parser.error("invalid token budget or deadline")
    if not re.fullmatch(r"[^@\s]+@(?:[0-9a-fA-F]{40}|[0-9a-fA-F]{64})", args.model):
        parser.error("pin the reader revision")
    call = transport(args.jobs_url, os.getenv("ANTFLY_INFERENCE_TOKEN"))
    if args.regions:
        if len(args.pages) != 1 or args.regions.stat().st_size > 4096:
            parser.error("expected one PNG and a plan up to 4096 bytes")
        plan = json.loads(args.regions.read_bytes())
        pages = regions(load_png(args.pages[0]), plan)
    else:
        pages = args.pages
    args.output.mkdir(mode=0o700)
    review = threading.Event()

    def process(index, path, stop):
        result = read_page(
            call,
            args.model,
            args.max_tokens,
            path if args.regions else load_png(path),
            args.timeout,
            stop,
        )
        if args.regions:
            result["source_sha256"] = plan["sha256"]
            result["region"] = plan["regions"][index]
            review.set()
        if result["findings"]:
            review.set()
        output = args.output / f"{index:06d}.json"
        temp = output.with_suffix(".part")
        with temp.open("x") as f:
            json.dump(result, f)
        temp.replace(output)

    run_window(pages, args.workers, process)
    return int(review.is_set())


if __name__ == "__main__":
    raise SystemExit(main())
