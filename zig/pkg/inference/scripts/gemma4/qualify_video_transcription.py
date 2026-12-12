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

"""Score a Gemma 4 audio-capable generator on paired MP4 and WebM speech clips."""

import argparse
import base64
import json
import urllib.error
import urllib.request
from pathlib import Path

from qualify_transcription import (
    decoded_pcm,
    file_sha,
    post,
    save,
    score,
    video_bytes,
    wav_bytes,
)


def verify_corrupt_webm(base, valid_body, soundtrack_only):
    mime = "audio/webm" if soundtrack_only else "video/webm"
    expected_error = "INVALID_AUDIO" if soundtrack_only else "INVALID_VIDEO"
    broken = {
        **valid_body,
        "messages": [
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "Transcribe the spoken words exactly."},
                    {
                        "type": "media",
                        "mime_type": mime,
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
            raise ValueError(f"Corrupt {mime} was accepted with HTTP {response.status}")
    except urllib.error.HTTPError as exc:
        with exc:
            if exc.code != 400 or json.load(exc).get("error") != expected_error:
                raise ValueError(f"Expected HTTP 400 {expected_error}") from exc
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
        or items["broken"]["error"]["code"] != expected_error
        or not items["valid"]["response"]["choices"][0]["message"]["content"]
    ):
        raise ValueError(
            f"Expected {expected_error} and a valid transcription in the same batch"
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--soundtrack-only",
        action="store_true",
        help="Send the same encoded containers as audio/mp4 and audio/webm to transcribe without frame processing",
    )
    parser.add_argument("--prompt", default="Transcribe the spoken words exactly.")
    parser.add_argument("--base-url", default="http://127.0.0.1:11433")
    parser.add_argument("--model", required=True)
    parser.add_argument(
        "--corpus-source",
        required=True,
        type=Path,
        help="LibriSpeech parquet receipt used by qualify_transcription.py",
    )
    parser.add_argument(
        "--distinct-speakers",
        action="store_true",
        help="Select the first utterance per speaker in shard order, then apply offset and limit",
    )
    parser.add_argument("--offset", type=int, default=0)
    parser.add_argument("--limit", type=int, default=4)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--include-wav",
        action="store_true",
        help="Also score the original audio without video frames or lossy encoding",
    )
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
    if args.distinct_speakers:
        speakers = pq.read_table(source["cache_path"], columns=["speaker_id"])
        first = {}
        for index, speaker in enumerate(speakers["speaker_id"].to_pylist()):
            first.setdefault(speaker, index)
        rows = corpus.take(
            list(first.values())[args.offset : args.offset + args.limit]
        ).to_pylist()
    else:
        rows = corpus.slice(args.offset, args.limit).to_pylist()
    if len(rows) != args.limit:
        parser.error("requested range exceeds corpus length")
    report = {
        "model": args.model,
        "corpus_sha256": digest,
        "offset": args.offset,
        "distinct_speakers": args.distinct_speakers,
        "prompt": args.prompt,
        "soundtrack_only": args.soundtrack_only,
        "expected_utterances": args.limit,
        "samples": [],
        "totals": {},
    }
    base = args.base_url.rstrip("/")
    modality = "audio" if args.soundtrack_only else "video"
    formats = [
        ("mp4", f"{modality}/mp4", "libx264"),
        ("webm", f"{modality}/webm", "libvpx"),
    ]
    if args.include_wav:
        formats.insert(0, ("wav", "audio/wav", None))
    for row in rows:
        samples = decoded_pcm(row["audio"]["bytes"])
        for container, mime, codec in formats:
            data = (
                wav_bytes(samples)
                if codec is None
                else video_bytes(samples, container, video_codec=codec)
            )
            parts = [
                {"type": "text", "text": args.prompt},
                {
                    "type": "media",
                    "mime_type": mime,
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
        verify_corrupt_webm(base, body, args.soundtrack_only)
        key = (
            "corrupt_audio_and_mixed_batch_passed"
            if args.soundtrack_only
            else "corrupt_video_and_mixed_batch_passed"
        )
        report[key] = True
        save(args.output, report)


if __name__ == "__main__":
    main()
