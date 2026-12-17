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

"""Download and prepare freely licensed speaker diarization eval corpora.

Writes everything under `~/.cache/antfly/diarization-corpora/` (never /tmp,
never the repo) and a `manifest.json` there mapping each corpus to its
license and a list of {uri, audio_path, rttm_path, uem, num_speakers}
entries, consumed by run.py and tune.py.

Corpora:

- VoxConverse test/dev: audio from a KAIST mirror (the official
  robots.ox.ac.uk host now requires a form-gated password), RTTM from the
  joonson/voxconverse GitHub repo. CC BY 4.0.
- AMI SDM (Array1-01) test/dev: audio from the official AMI corpus mirror,
  "only_words" RTTM/UEM and the test/dev meeting lists from
  pyannote/AMI-diarization-setup. CC BY 4.0 (the corpus's own
  license.shtml page still contains stale pre-2017 non-commercial text
  alongside the current CC BY 4.0 statement; the 2017 relicense notice on
  groups.inf.ed.ac.uk/ami/download/ is authoritative).
- AISHELL-4 test (OpenSLR SLR111): a freely downloadable Mandarin multilingual
  set. CC BY-SA 4.0. Ships Praat TextGrid annotations, not RTTM; converted
  here. Two sessions are known-bad in the archive (skipped, matching
  lhotse's aishell4 recipe): 20200622_M_R002S07C01, 20200710_M_R002S06C01.
- CALLHOME: LDC-licensed, never downloaded. `--callhome-dir` points at an
  existing local copy laid out as matching `<uri>.wav`/`<uri>.rttm` pairs
  (prepare your own RTTM if the local copy only has LDC's own transcript
  format; this harness does not convert it).

Downloads are resumable (HTTP Range) and verified by size (and SHA-256 when
pinned below); a `.complete.json` sidecar records the verified digest so a
rerun does not re-hash untouched files.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
from pathlib import Path
import sys
import tarfile
import zipfile

from score import parse_rttm, write_rttm, Segment

LOG = logging.getLogger("diarization.corpora")

DEFAULT_CACHE_DIR = Path.home() / ".cache" / "antfly" / "diarization-corpora"

VOXCONVERSE_LICENSE = "CC BY 4.0"
VOXCONVERSE_LICENSE_URL = "https://github.com/joonson/voxconverse/blob/master/README.md"
VOXCONVERSE_AUDIO_URL = {
    "test": "https://mm.kaist.ac.kr/datasets/voxconverse/data/voxconverse_test_wav.zip",
    "dev": "https://mm.kaist.ac.kr/datasets/voxconverse/data/voxconverse_dev_wav.zip",
}
# Official host requires a form-gated password; kept as a documented fallback.
VOXCONVERSE_AUDIO_URL_OFFICIAL = {
    "test": "https://www.robots.ox.ac.uk/~vgg/data/voxconverse/data/voxconverse_test_wav.zip",
    "dev": "https://www.robots.ox.ac.uk/~vgg/data/voxconverse/data/voxconverse_dev_wav.zip",
}
VOXCONVERSE_AUDIO_SIZE = {"test": 4_272_764_397, "dev": 1_988_647_478}
VOXCONVERSE_RTTM_REPO_ZIP = "https://github.com/joonson/voxconverse/archive/master.zip"

AMI_LICENSE = "CC BY 4.0"
AMI_LICENSE_URL = "https://groups.inf.ed.ac.uk/ami/download/"
AMI_LICENSE_NOTE = (
    "groups.inf.ed.ac.uk/ami/corpus/license.shtml still contains stale "
    "pre-2017 non-commercial/ShareAlike text alongside a CC BY 4.0 "
    "statement; the 2017 relicense notice on the download page is treated "
    "as authoritative."
)
AMI_SETUP_RAW = "https://raw.githubusercontent.com/pyannote/AMI-diarization-setup/main"
AMI_AUDIO_URL = "https://groups.inf.ed.ac.uk/ami/AMICorpusMirror/amicorpus/{meeting}/audio/{meeting}.Array1-01.wav"

AISHELL4_LICENSE = "CC BY-SA 4.0"
AISHELL4_LICENSE_URL = "https://www.openslr.org/111/"
AISHELL4_AUDIO_URL = "https://openslr.trmal.net/resources/111/test.tar.gz"
AISHELL4_SIZE = 5_241_010_904
AISHELL4_BAD_SESSIONS = {"20200622_M_R002S07C01", "20200710_M_R002S06C01"}

CALLHOME_LICENSE = (
    "LDC User Agreement (not freely redistributable; local copy required)"
)


# --------------------------------------------------------------------------
# Download primitives
# --------------------------------------------------------------------------


def _complete_marker(path: Path) -> Path:
    return path.with_name(path.name + ".complete.json")


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for block in iter(lambda: handle.read(8 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def download_file(
    url: str,
    dest: Path,
    expected_size: int | None = None,
    expected_sha256: str | None = None,
    session=None,
) -> Path:
    """Resumable, verified download. Idempotent via a `.complete.json` sidecar."""
    import requests

    session = session or requests.Session()
    dest.parent.mkdir(parents=True, exist_ok=True)
    marker = _complete_marker(dest)

    if marker.exists() and dest.exists():
        receipt = json.loads(marker.read_text())
        if receipt.get("size") == dest.stat().st_size:
            return dest
        LOG.warning("stale completion marker for %s, re-verifying", dest)

    partial = dest.with_name(dest.name + ".partial")
    resume_from = partial.stat().st_size if partial.exists() else 0
    headers = {"Range": f"bytes={resume_from}-"} if resume_from else {}

    with session.get(url, headers=headers, stream=True, timeout=60) as response:
        if resume_from and response.status_code == 200:
            # Server ignored Range: start over rather than duplicate bytes.
            resume_from = 0
            partial.unlink(missing_ok=True)
        elif response.status_code not in (200, 206):
            raise RuntimeError(f"GET {url} -> HTTP {response.status_code}")
        mode = "ab" if resume_from else "wb"
        with partial.open(mode) as handle:
            for chunk in response.iter_content(chunk_size=1 << 20):
                if chunk:
                    handle.write(chunk)

    size = partial.stat().st_size
    if expected_size is not None and size != expected_size:
        raise RuntimeError(
            f"{url}: downloaded {size} bytes, expected {expected_size}; "
            f"partial file kept at {partial} for a resumed retry"
        )
    digest = _sha256(partial) if expected_sha256 else None
    if expected_sha256 is not None and digest != expected_sha256:
        raise RuntimeError(f"{url}: SHA-256 mismatch ({digest} != {expected_sha256})")

    partial.replace(dest)
    marker.write_text(
        json.dumps(
            {"size": size, "sha256": digest or _sha256(dest), "url": url}, indent=2
        )
    )
    return dest


def _get_text(url: str, session=None) -> str:
    import requests

    session = session or requests.Session()
    response = session.get(url, timeout=30)
    response.raise_for_status()
    return response.text


def _extract_zip(archive: Path, into: Path) -> None:
    into.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(archive) as zf:
        zf.extractall(into)


def _extract_tar(archive: Path, into: Path) -> None:
    into.mkdir(parents=True, exist_ok=True)
    with tarfile.open(archive) as tf:
        tf.extractall(into, filter="data")


def _find_one(root: Path, name: str) -> Path | None:
    matches = list(root.rglob(name))
    return matches[0] if matches else None


# --------------------------------------------------------------------------
# VoxConverse
# --------------------------------------------------------------------------


def prepare_voxconverse(cache_dir: Path, split: str, session=None) -> dict:
    assert split in ("test", "dev")
    root = cache_dir / "voxconverse"
    audio_zip = root / f"{split}_wav.zip"
    download_file(
        VOXCONVERSE_AUDIO_URL[split],
        audio_zip,
        expected_size=VOXCONVERSE_AUDIO_SIZE[split],
        session=session,
    )
    audio_dir = root / f"{split}_audio"
    if not audio_dir.exists():
        _extract_zip(audio_zip, audio_dir)

    rttm_zip = root / "voxconverse-repo.zip"
    download_file(VOXCONVERSE_RTTM_REPO_ZIP, rttm_zip, session=session)
    rttm_dir = root / "rttm_repo"
    if not rttm_dir.exists():
        _extract_zip(rttm_zip, rttm_dir)
    split_rttm_dir = _find_one(rttm_dir, split)
    if split_rttm_dir is None or not split_rttm_dir.is_dir():
        raise RuntimeError(f"voxconverse repo archive has no {split}/ directory")

    files = []
    total_bytes = 0
    for rttm_path in sorted(split_rttm_dir.glob("*.rttm")):
        uri = rttm_path.stem
        audio_path = _find_one(audio_dir, f"{uri}.wav")
        if audio_path is None:
            LOG.warning("no audio for voxconverse %s uri %s, skipping", split, uri)
            continue
        ref_segments = parse_rttm(rttm_path).get(uri, [])
        num_speakers = len({s.speaker for s in ref_segments})
        total_bytes += audio_path.stat().st_size
        files.append(
            {
                "uri": uri,
                "audio_path": str(audio_path),
                "rttm_path": str(rttm_path),
                "uem": None,
                "num_speakers": num_speakers,
            }
        )
    return {
        "license": VOXCONVERSE_LICENSE,
        "license_url": VOXCONVERSE_LICENSE_URL,
        "source": VOXCONVERSE_AUDIO_URL[split],
        "num_files": len(files),
        "total_audio_bytes": total_bytes,
        "files": files,
    }


# --------------------------------------------------------------------------
# AMI SDM
# --------------------------------------------------------------------------


def _ami_meetings(split: str, session=None) -> list[str]:
    text = _get_text(f"{AMI_SETUP_RAW}/lists/{split}.meetings.txt", session=session)
    return [line.strip() for line in text.splitlines() if line.strip()]


def _ami_uem_candidates(split: str, meeting: str) -> list[str]:
    return [
        f"{AMI_SETUP_RAW}/only_words/uems/{split}/{meeting}.uem",
        f"{AMI_SETUP_RAW}/uems/{split}/{meeting}.uem",
    ]


def prepare_ami_sdm(cache_dir: Path, split: str, session=None) -> dict:
    assert split in ("test", "dev")
    root = cache_dir / "ami_sdm"
    meetings = _ami_meetings(split, session=session)

    files = []
    total_bytes = 0
    for meeting in meetings:
        rttm_path = root / "rttm" / split / f"{meeting}.rttm"
        rttm_path.parent.mkdir(parents=True, exist_ok=True)
        if not rttm_path.exists():
            rttm_path.write_text(
                _get_text(
                    f"{AMI_SETUP_RAW}/only_words/rttms/{split}/{meeting}.rttm",
                    session=session,
                )
            )

        uem_path = root / "uem" / split / f"{meeting}.uem"
        uem_path.parent.mkdir(parents=True, exist_ok=True)
        uem_text = None
        if not uem_path.exists():
            for candidate in _ami_uem_candidates(split, meeting):
                try:
                    uem_text = _get_text(candidate, session=session)
                    break
                except Exception as error:  # noqa: BLE001 - try next candidate
                    LOG.debug("AMI UEM candidate failed %s: %s", candidate, error)
            if uem_text is not None:
                uem_path.write_text(uem_text)
        has_uem = uem_path.exists() and uem_path.stat().st_size > 0

        audio_path = root / "audio" / f"{meeting}.Array1-01.wav"
        download_file(
            AMI_AUDIO_URL.format(meeting=meeting), audio_path, session=session
        )

        speakers = {s.speaker for s in parse_rttm(rttm_path).get(meeting, [])}
        uem_regions = None
        if has_uem:
            from score import parse_uem

            uem_regions = parse_uem(uem_path).get(meeting)

        total_bytes += audio_path.stat().st_size
        files.append(
            {
                "uri": meeting,
                "audio_path": str(audio_path),
                "rttm_path": str(rttm_path),
                "uem": uem_regions,
                "uem_path": str(uem_path) if has_uem else None,
                "num_speakers": len(speakers),
            }
        )
    return {
        "license": AMI_LICENSE,
        "license_url": AMI_LICENSE_URL,
        "license_note": AMI_LICENSE_NOTE,
        "source": AMI_AUDIO_URL,
        "num_files": len(files),
        "total_audio_bytes": total_bytes,
        "files": files,
    }


# --------------------------------------------------------------------------
# AISHELL-4 (multilingual)
# --------------------------------------------------------------------------


def textgrid_to_segments(path: Path) -> list[Segment]:
    """Convert a Praat TextGrid (one tier per speaker) into Segments.

    Non-empty intervals (nonblank text) on a tier are that tier's speech;
    the tier name becomes the speaker label.
    """
    import textgrid

    tg = textgrid.TextGrid.fromFile(str(path))
    segments = []
    for tier in tg.tiers:
        label = tier.name or "UNKNOWN"
        for interval in tier.intervals:
            mark = (interval.mark or "").strip()
            if not mark:
                continue
            if interval.maxTime <= interval.minTime:
                continue
            segments.append(
                Segment(label, float(interval.minTime), float(interval.maxTime))
            )
    return segments


AISHELL4_SAMPLE_RATE = 16000


def first_channel_wav(source: Path, target: Path, block_frames: int = 1 << 20) -> None:
    """Write the first channel of `source` as 16-bit mono WAV.

    AISHELL-4 ships 8-channel FLAC from a microphone array. The systems take
    mono WAV, and the 8-channel files exceed the CLI's input limit, so the
    first array channel (the usual single-distant-microphone choice) is
    written once at prepare time.
    """
    import soundfile

    if target.exists():
        return
    partial = target.with_suffix(".partial.wav")
    with soundfile.SoundFile(str(source)) as reader:
        if reader.samplerate != AISHELL4_SAMPLE_RATE:
            raise ValueError(
                f"{source}: expected {AISHELL4_SAMPLE_RATE} Hz, got {reader.samplerate}"
            )
        with soundfile.SoundFile(
            str(partial),
            "w",
            samplerate=reader.samplerate,
            channels=1,
            subtype="PCM_16",
            format="WAV",
        ) as writer:
            for block in reader.blocks(blocksize=block_frames, always_2d=True):
                writer.write(block[:, 0])
    partial.rename(target)


def prepare_aishell4_test(cache_dir: Path, session=None) -> dict:
    root = cache_dir / "aishell4"
    archive = root / "test.tar.gz"
    download_file(
        AISHELL4_AUDIO_URL, archive, expected_size=AISHELL4_SIZE, session=session
    )
    extracted = root / "test"
    if not extracted.exists():
        _extract_tar(archive, root)

    wav_dir = _find_one(root, "wav") or extracted / "wav"
    textgrid_dir = _find_one(root, "TextGrid") or extracted / "TextGrid"
    rttm_dir = root / "rttm"
    rttm_dir.mkdir(parents=True, exist_ok=True)
    mono_dir = root / "mono"
    mono_dir.mkdir(parents=True, exist_ok=True)

    files = []
    total_bytes = 0
    for tg_path in sorted(textgrid_dir.glob("*.TextGrid")):
        uri = tg_path.stem
        if uri in AISHELL4_BAD_SESSIONS:
            LOG.info("skipping known-bad AISHELL-4 session %s", uri)
            continue
        array_path = wav_dir / f"{uri}.flac"
        if not array_path.exists():
            LOG.warning("no audio for AISHELL-4 uri %s, skipping", uri)
            continue
        audio_path = mono_dir / f"{uri}.wav"
        first_channel_wav(array_path, audio_path)
        segments = textgrid_to_segments(tg_path)
        rttm_path = rttm_dir / f"{uri}.rttm"
        write_rttm(rttm_path, uri, segments)
        total_bytes += audio_path.stat().st_size
        files.append(
            {
                "uri": uri,
                "audio_path": str(audio_path),
                "rttm_path": str(rttm_path),
                "uem": None,
                "num_speakers": len({s.speaker for s in segments}),
            }
        )
    return {
        "license": AISHELL4_LICENSE,
        "license_url": AISHELL4_LICENSE_URL,
        "source": AISHELL4_AUDIO_URL,
        "num_files": len(files),
        "total_audio_bytes": total_bytes,
        "files": files,
        "note": "Mandarin meeting speech, first array channel as mono WAV; annotations converted here from Praat TextGrid.",
    }


# --------------------------------------------------------------------------
# CALLHOME (local copy only, never downloaded)
# --------------------------------------------------------------------------


def prepare_callhome_local(callhome_dir: Path) -> dict:
    """Index an existing local CALLHOME copy; LDC data is never fetched.

    Expects `<uri>.wav` (or `.sph`) paired with a `<uri>.rttm` already
    present in `callhome_dir` (recursively). This harness does not convert
    CALLHOME's own transcript format to RTTM.
    """
    files = []
    total_bytes = 0
    for rttm_path in sorted(callhome_dir.rglob("*.rttm")):
        uri = rttm_path.stem
        audio_path = None
        for ext in (".wav", ".sph"):
            candidate = _find_one(callhome_dir, f"{uri}{ext}")
            if candidate is not None:
                audio_path = candidate
                break
        if audio_path is None:
            LOG.warning("no local audio for CALLHOME uri %s, skipping", uri)
            continue
        speakers = {s.speaker for s in parse_rttm(rttm_path).get(uri, [])}
        total_bytes += audio_path.stat().st_size
        files.append(
            {
                "uri": uri,
                "audio_path": str(audio_path),
                "rttm_path": str(rttm_path),
                "uem": None,
                "num_speakers": len(speakers),
            }
        )
    return {
        "license": CALLHOME_LICENSE,
        "license_url": None,
        "source": str(callhome_dir),
        "num_files": len(files),
        "total_audio_bytes": total_bytes,
        "files": files,
    }


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


PREPARERS = {
    "voxconverse_test": lambda cache_dir, session: prepare_voxconverse(
        cache_dir, "test", session
    ),
    "voxconverse_dev": lambda cache_dir, session: prepare_voxconverse(
        cache_dir, "dev", session
    ),
    "ami_sdm_test": lambda cache_dir, session: prepare_ami_sdm(
        cache_dir, "test", session
    ),
    "ami_sdm_dev": lambda cache_dir, session: prepare_ami_sdm(
        cache_dir, "dev", session
    ),
    "aishell4_test": lambda cache_dir, session: prepare_aishell4_test(
        cache_dir, session
    ),
}


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache-dir", default=str(DEFAULT_CACHE_DIR))
    parser.add_argument(
        "--corpora",
        default="voxconverse_test,ami_sdm_test",
        help=f"Comma-separated subset of {sorted(PREPARERS)}",
    )
    parser.add_argument(
        "--callhome-dir", default=None, help="Existing local CALLHOME copy"
    )
    parser.add_argument("--callhome-name", default="callhome_local")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)

    cache_dir = Path(args.cache_dir)
    cache_dir.mkdir(parents=True, exist_ok=True)
    manifest_path = cache_dir / "manifest.json"
    manifest = {"corpora": {}}
    if manifest_path.exists():
        manifest = json.loads(manifest_path.read_text())

    import requests

    session = requests.Session()

    requested = [name.strip() for name in args.corpora.split(",") if name.strip()]
    for name in requested:
        if name not in PREPARERS:
            raise SystemExit(
                f"unknown corpus {name!r}; choose from {sorted(PREPARERS)}"
            )
        LOG.info("preparing %s", name)
        manifest["corpora"][name] = PREPARERS[name](cache_dir, session)

    if args.callhome_dir:
        manifest["corpora"][args.callhome_name] = prepare_callhome_local(
            Path(args.callhome_dir)
        )

    manifest_path.write_text(json.dumps(manifest, indent=2))
    for name in requested + ([args.callhome_name] if args.callhome_dir else []):
        entry = manifest["corpora"][name]
        print(
            f"{name}: {entry['num_files']} files, "
            f"{entry['total_audio_bytes'] / 1e9:.2f} GB, license={entry['license']}"
        )
    print(f"manifest written to {manifest_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
