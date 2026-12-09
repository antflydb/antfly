#!/usr/bin/env python3
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Score a Gemma 4 audio-capable generator on paired MP4 and WebM speech clips."""

import argparse
import base64
import json
import urllib.error
import urllib.request
from pathlib import Path

from qualify_transcription import decoded_pcm, file_sha, post, save, score, video_bytes


def verify_corrupt_webm(base, valid_body):
    broken = {
        **valid_body,
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Transcribe the spoken words exactly."},
                    {
                        "type": "media",
                        "mime_type": "video/webm",
                        "data": base64.b64encode(bytes.fromhex("1a45dfa3")).decode(
                            "ascii"
                        ),
                    },
                ],
            }
        ],
    }
    request = urllib.request.Request(
        base + "/ai/v1/generate",
        json.dumps(broken).encode(),
        {"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=600) as response:
            raise ValueError(f"Corrupt video was accepted with HTTP {response.status}")
    except urllib.error.HTTPError as exc:
        with exc:
            if exc.code != 400 or json.load(exc).get("error") != "INVALID_VIDEO":
                raise ValueError("Expected HTTP 400 INVALID_VIDEO") from exc
    batch, _, _ = post(
        base,
        "/ai/v1/generate/batch",
        {
            "requests": [
                {"custom_id": "broken", "body": broken},
                {"custom_id": "valid", "body": valid_body},
            ]
        },
    )
    items = {item["custom_id"]: item for item in batch["data"]}
    if (
        len(batch["data"]) != 2
        or items["broken"]["error"]["code"] != "INVALID_VIDEO"
        or not items["valid"]["response"]["choices"][0]["message"]["content"]
    ):
        raise ValueError(
            "Expected an invalid-video item and a valid transcription in the same batch"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:11433")
    parser.add_argument("--model", required=True)
    parser.add_argument(
        "--corpus-source",
        required=True,
        type=Path,
        help="LibriSpeech parquet receipt used by qualify_transcription.py",
    )
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=4)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--check-errors",
        action="store_true",
        help="Verify corrupt video rejection and a mixed valid/invalid batch",
    )
    args = parser.parse_args()
    if args.limit < 1 or args.offset < 0:
        parser.error("limit must be positive and offset nonnegative")

    import pyarrow.parquet as pq

    source = json.loads(args.corpus_source.read_text())
    digest = file_sha(source["cache_path"])
    if digest != source["file"]["lfs"]["sha256"]:
        raise ValueError("Corpus checksum mismatch")
    corpus = pq.read_table(source["cache_path"], columns=["audio", "id", "text"])
    rows = corpus.slice(args.offset, args.limit).to_pylist()
    if len(rows) != args.limit:
        parser.error("requested range exceeds corpus length")
    report = {
        "model": args.model,
        "corpus_sha256": digest,
        "offset": args.offset,
        "expected_utterances": args.limit,
        "samples": [],
        "totals": {},
    }
    base = args.base_url.rstrip("/")
    for row in rows:
        samples = decoded_pcm(row["audio"]["bytes"])
        for container, codec in (("mp4", "libx264"), ("webm", "libvpx")):
            data = video_bytes(samples, container, video_codec=codec)
            parts = [
                {"type": "text", "text": "Transcribe the spoken words exactly."},
                {
                    "type": "media",
                    "mime_type": f"video/{container}",
                    "data": base64.b64encode(data).decode("ascii"),
                },
            ]
            body = {
                "model": args.model,
                "backend": "cuda",
                "cache_dtype": "f16",
                "messages": [{"role": "user", "content": parts}],
                "max_tokens": 256,
                "temperature": 0,
                "prompt_cache": False,
                "chat_template_kwargs": {"enable_thinking": False},
            }
            result, elapsed, _ = post(base, "/ai/v1/generate", body)
            (choice,) = result["choices"]
            text = choice["message"]["content"]
            counts = score(row["text"], text)
            report["samples"].append(
                {
                    "id": row["id"],
                    "container": container,
                    "seconds_audio": len(samples) / 16000,
                    "seconds_request": elapsed,
                    "reference": row["text"],
                    "text": text,
                    "usage": result["usage"],
                    "finish_reason": choice["finish_reason"],
                    **counts,
                }
            )
            totals = report["totals"].setdefault(
                container, {"errors": 0, "reference_words": 0}
            )
            for key in ("errors", "reference_words"):
                totals[key] += counts[key]
            totals["wer"] = totals["errors"] / totals["reference_words"]
            save(args.output, report)
    if args.check_errors:
        verify_corrupt_webm(base, body)
        report["corrupt_video_and_mixed_batch_passed"] = True
        save(args.output, report)


if __name__ == "__main__":
    main()
