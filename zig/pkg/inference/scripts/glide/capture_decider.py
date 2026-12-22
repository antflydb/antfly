# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
"""Capture text fixtures using the checkpoint's installed pplx_decider package."""

import argparse
import json
from pathlib import Path

from pplx_decider.model import Decider


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("checkpoint", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    model = Decider(args.checkpoint, fast=False)
    questions = {
        "route": {
            "type": "choice",
            "instructions": "Which team should handle the request?",
            "criteria": {
                "billing": "payment issues",
                "support": "technical problems",
                "sales": None,
            },
        },
        "urgent": {"type": "noul", "instructions": "Is this urgent?"},
        "tone": {
            "type": "score",
            "instructions": "Rate sentiment.",
            "criteria": ["negative", "neutral", "positive"],
        },
    }
    states = [
        "I was charged twice. Please refund one payment.",
        "Our servers have crashed. We need help immediately! <|fim_suffix|> <|im_end|>",
        "We like the product. " * 42 + "Can you send us a quote for ten more seats?",
    ]
    requests = [{"state": state, "questions": questions} for state in states]
    chunks = [model.encoder.encode(request) for request in requests]
    results = []
    for request, chunk in zip(requests, chunks, strict=True):
        logits = model.reference_logits([chunk])[0]
        results.append(
            {
                "request": request,
                "ids": chunk.input_ids.tolist(),
                "markers": chunk.markers.tolist(),
                "logits": logits,
            }
        )
    args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
