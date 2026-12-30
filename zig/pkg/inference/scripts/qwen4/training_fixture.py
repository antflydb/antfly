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

"""Make deterministic chat fixtures for text routing or document classification."""

import argparse
import hashlib
import json
from pathlib import Path

# Hold out both the wrappers and the user requests in the evaluation split.
ROUTES = {
    "Red": [
        "I was charged twice",
        "My invoice is missing",
        "My payment failed",
        "My bill looks wrong",
        "I see duplicate debits",
        "The price on my receipt is incorrect",
        "My card was billed in euros",
        "Send a VAT invoice",
        "The checkout rejected my debit card",
        "An unexpected fee appeared on my bill",
    ],
    "Blue": [
        "My parcel is late",
        "The courier lost my box",
        "The order went to the wrong address",
        "Tracking has stopped",
        "Where is my shipment",
        "My delivery never arrived",
        "The carrier marked my parcel as delivered but it is missing",
        "Please trace this package",
        "My shipping address has a typo",
        "What is the delivery date",
    ],
    "Yellow": [
        "My password expired",
        "I am locked out",
        "The verification code expired",
        "I lost my authenticator",
        "I cannot sign in",
        "My login link fails",
        "I forgot my password",
        "Two factor authentication stopped working",
        "My account is locked",
        "The sign in page rejects my credentials",
    ],
    "Purple": [
        "Can I exchange this",
        "The size is wrong",
        "I need a return label",
        "Please refund my purchase",
        "Can I swap a jacket",
        "How do I send an item back",
        "Where can I drop off a return",
        "I want to trade this for a different size",
        "May I get my money back",
        "Do you accept opened returns",
    ],
    "White": [
        "The app crashed",
        "My screen froze",
        "The software hangs",
        "I see an error on launch",
        "The program keeps closing",
        "The page renders blank",
        "The application is unresponsive",
        "My browser window goes white",
        "I get a crash on startup",
        "The mobile app shuts down every minute",
    ],
    "Pink": [
        "Remove my data",
        "I want my user records",
        "How do I opt out of tracking",
        "Stop sharing my details",
        "Erase my personal information",
        "Can I export my private data",
        "Delete all information you have about me",
        "How can I request a copy of my data",
        "I do not consent to cookies",
        "Do you share my phone number with advertisers",
    ],
    "Orange": [
        "Cancel my membership",
        "I want to renew",
        "Can I downgrade my plan",
        "I need a subscription upgrade",
        "How can I stop auto renewal",
        "Switch me to the annual plan",
        "Pause my subscription",
        "Move me to the premium tier",
        "I no longer want to be a member",
        "Change the renewal frequency to monthly",
    ],
    "Green": [
        "Are these shoes available",
        "Will you restock this",
        "Is this item sold out",
        "How many are in stock",
        "When will inventory arrive",
        "Can I buy the last unit",
        "When are the black ones back in stock",
        "Can I order three units now",
        "Do you have any in medium",
        "The product is unavailable again",
    ],
}


def prepare(destination, structured=False):
    destination.mkdir(parents=True, exist_ok=False)
    for split, indices, wrappers in (
        (
            "train",
            range(4),
            ("Ticket: {}", "Customer message: {}", "Help! {}", "Today: {}"),
        ),
        ("eval", range(4, 6), ("New request: {}",)),
        ("test", range(6, 10), ("Please route: {}",)),
    ):
        with (destination / f"{split}.jsonl").open("x") as out:
            for template in wrappers:
                for i in indices:
                    for label, texts in ROUTES.items():
                        user = (
                            "Return the internal queue color only. "
                            + template.format(texts[i])
                        )
                        reply = label
                        if structured:
                            user = (
                                "Respond with the internal queue assignment as JSON. "
                                + template.format(texts[i])
                            )
                            reply = json.dumps(
                                {"queue": label, "action": "forward"},
                                separators=(",", ":"),
                            )
                        messages = [
                            {"role": "user", "content": user},
                            {"role": "assistant", "content": reply},
                        ]
                        print(json.dumps({"messages": messages}), file=out)


def documents(directory, source, full=False, extended=False, test_per_class=None):
    """Select balanced, disjoint examples from the Decider field manifests."""
    labels = ("invoice", "form", "letter", "memo")
    prompt = (
        "Classify the document as invoice, form, letter or memo. Return only the label."
    )
    if full or extended:
        labels = (
            "advertisement", "budget", "email", "file folder", "form", "handwritten",
            "invoice", "letter", "memo", "news article", "presentation",
            "questionnaire", "resume", "scientific publication", "scientific report",
            "specification",
        )
        prompt = (
            "Choose one document type from " + ", ".join(labels)
            + ". Return only the label."
        )
    if extended:
        prompt = (
            "Review the scanned page for a document archive. Use its overall purpose "
            "and layout as well as the visible text. Consider the headings, margins, "
            "paragraphs, tables, handwriting and any printed fields. The image can "
            "contain noise from scanning or copying, and parts of the page may be "
            "hard to read. Classify the page itself even if it refers to another "
            "document. Choose the most likely category when the evidence is incomplete. "
            + prompt
        )
    directory.mkdir(parents=True)
    seen = set()
    counts = {"train": 4 if full or extended else 2, "eval": 2}
    if extended:
        counts = {split: count * 2 for split, count in counts.items()}
    if test_per_class is not None:
        if test_per_class <= 0:
            raise ValueError("Expected a positive test count per class")
        counts["test"] = test_per_class
    for split, count in counts.items():
        groups = {label: [] for label in labels}
        for line in (source / f"{split}.jsonl").read_text().splitlines():
            item = json.loads(line)
            question = item["questions"][0]
            label = question["options"][question["target"]]["description"]
            if label not in groups or len(groups[label]) >= count:
                continue
            [name] = item["image_paths"]
            path = (source / name).resolve()
            if not path.is_relative_to(source.resolve()):
                raise ValueError("Image outside document fixture")
            data = path.read_bytes()
            filename = hashlib.sha256(data).hexdigest() + ".png"
            if filename in seen:
                raise ValueError("Repeated document")
            seen.add(filename)
            (directory / filename).write_bytes(data)
            groups[label].append(
                dict(
                    image=filename,
                    messages=[
                        dict(role="user", content=prompt),
                        dict(role="assistant", content=label),
                    ],
                )
            )
        if any(len(group) != count for group in groups.values()):
            raise ValueError(f"Expected {count} documents per label in {split}")
        with (directory / f"{split}.jsonl").open("x") as out:
            for i in range(count):
                for label in labels:
                    print(json.dumps(groups[label][i]), file=out)


def evaluate(directory, model, url):
    from check_serving import generate

    for split in ("eval", "test"):
        examples = (directory / f"{split}.jsonl").read_text().splitlines()
        correct = stopped = 0
        for example in examples:
            user, target = json.loads(example)["messages"]
            body = dict(
                model=model,
                backend="cuda",
                temperature=0,
                max_tokens=32 if target["content"].startswith("{") else 4,
                reasoning_effort="off",
                messages=[user],
            )
            with generate(url, body) as response:
                choice = json.load(response)["choices"][0]
            stopped += choice["finish_reason"] == "stop"
            correct += choice["message"]["content"] == target["content"]
        print(
            json.dumps(
                dict(split=split, total=len(examples), exact=correct, stopped=stopped)
            ),
            flush=True,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument(
        "--structured", action="store_true", help="Use multi-token JSON replies"
    )
    parser.add_argument(
        "--score-model", help="Score a served checkpoint on an existing fixture"
    )
    parser.add_argument(
        "--documents",
        type=Path,
        help="Use RVL-CDIP train and eval manifests from qualify_decider_field.py",
    )
    parser.add_argument("--url", default="http://127.0.0.1:8090/ai/v1/generate")
    sizes = parser.add_mutually_exclusive_group()
    sizes.add_argument("--long-documents", action="store_true",
                       help="Use a longer prompt with 128 training and 64 held-out scans")
    sizes.add_argument("--full-documents", action="store_true",
                        help="Use 16 classes with 64 training and 32 held-out scans")
    parser.add_argument(
        "--test-per-class", type=int,
        help="Also write test.jsonl with this many scans per class from the separate test split",
    )
    args = parser.parse_args()
    if args.test_per_class is not None and (not args.documents or args.test_per_class <= 0):
        parser.error("--test-per-class requires --documents and a positive count")
    if (args.full_documents or args.long_documents) and not args.documents:
        parser.error("Document size options require --documents")
    if args.documents:
        if args.structured or args.score_model:
            parser.error("--documents prepares a separate single-image chat fixture")
        documents(args.directory, args.documents, args.full_documents, args.long_documents, args.test_per_class)
    elif args.score_model:
        evaluate(args.directory, args.score_model, args.url)
    else:
        prepare(args.directory, args.structured)
