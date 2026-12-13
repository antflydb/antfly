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

"""Tests for corpora.py that do not touch the network.

Network-backed preparers (prepare_voxconverse, prepare_ami_sdm,
prepare_aishell4_test) are exercised only through main()'s CLI dispatch with
PREPARERS monkeypatched to canned results, and through their pure helpers
(_ami_uem_candidates). download_file itself is tested against a fake
`requests` module.
"""

import hashlib
import json

import pytest

import corpora


class _FakeResponse:
    def __init__(self, status_code, chunks, headers=None):
        self.status_code = status_code
        self._chunks = chunks
        self.headers = headers or {}

    def iter_content(self, chunk_size):
        yield from self._chunks

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"HTTP {self.status_code}")


class _FakeSession:
    def __init__(self, responder):
        self._responder = responder

    def get(self, url, headers=None, stream=None, timeout=None):
        return self._responder(url, headers or {})


def test_download_file_fresh(tmp_path):
    body = b"hello world"

    def responder(url, headers):
        assert "Range" not in headers
        return _FakeResponse(200, [body])

    dest = tmp_path / "f.bin"
    corpora.download_file(
        "http://example/f.bin",
        dest,
        expected_size=len(body),
        session=_FakeSession(responder),
    )
    assert dest.read_bytes() == body
    assert corpora._complete_marker(dest).exists()


def test_download_file_is_idempotent_without_renetworking(tmp_path):
    calls = []

    def responder(url, headers):
        calls.append(headers)
        return _FakeResponse(200, [b"data"])

    dest = tmp_path / "f.bin"
    session = _FakeSession(responder)
    corpora.download_file(
        "http://example/f.bin", dest, expected_size=4, session=session
    )
    assert len(calls) == 1
    corpora.download_file(
        "http://example/f.bin", dest, expected_size=4, session=session
    )
    assert len(calls) == 1  # second call short-circuits on the completion marker


def test_download_file_resumes_partial(tmp_path):
    dest = tmp_path / "f.bin"
    partial = dest.with_name(dest.name + ".partial")
    partial.write_bytes(b"hel")

    seen_headers = []

    def responder(url, headers):
        seen_headers.append(dict(headers))
        return _FakeResponse(206, [b"lo world"])

    corpora.download_file(
        "http://example/f.bin",
        dest,
        expected_size=len(b"hello world"),
        session=_FakeSession(responder),
    )
    assert seen_headers[0]["Range"] == "bytes=3-"
    assert dest.read_bytes() == b"hello world"


def test_download_file_restarts_when_server_ignores_range(tmp_path):
    dest = tmp_path / "f.bin"
    partial = dest.with_name(dest.name + ".partial")
    partial.write_bytes(b"garbage-from-a-truncated-previous-run")

    def responder(url, headers):
        # Server returns 200 (whole body) even though we asked for a range.
        return _FakeResponse(200, [b"hello world"])

    corpora.download_file(
        "http://example/f.bin",
        dest,
        expected_size=len(b"hello world"),
        session=_FakeSession(responder),
    )
    assert dest.read_bytes() == b"hello world"


def test_download_file_rejects_size_mismatch(tmp_path):
    def responder(url, headers):
        return _FakeResponse(200, [b"short"])

    dest = tmp_path / "f.bin"
    with pytest.raises(RuntimeError):
        corpora.download_file(
            "http://example/f.bin",
            dest,
            expected_size=999,
            session=_FakeSession(responder),
        )
    # The partial file is kept (not the final dest) so a retry can resume.
    assert not dest.exists()
    assert (dest.with_name(dest.name + ".partial")).exists()


def test_download_file_verifies_sha256(tmp_path):
    body = b"hello world"
    digest = hashlib.sha256(body).hexdigest()

    def responder(url, headers):
        return _FakeResponse(200, [body])

    dest = tmp_path / "f.bin"
    corpora.download_file(
        "http://example/f.bin",
        dest,
        expected_size=len(body),
        expected_sha256=digest,
        session=_FakeSession(responder),
    )
    receipt = json.loads(corpora._complete_marker(dest).read_text())
    assert receipt["sha256"] == digest


def test_ami_uem_candidates_tries_only_words_prefix_first():
    candidates = corpora._ami_uem_candidates("test", "IS1009a")
    assert candidates[0].endswith("only_words/uems/test/IS1009a.uem")
    assert candidates[1].endswith("uems/test/IS1009a.uem")


def test_prepare_callhome_local_matches_wav_and_sph(tmp_path):
    (tmp_path / "a.wav").write_bytes(b"\x00" * 10)
    (tmp_path / "a.rttm").write_text(
        "SPEAKER a 1 0.0 1.0 <NA> <NA> SPEAKER_00 <NA> <NA>\n"
    )
    (tmp_path / "b.sph").write_bytes(b"\x00" * 20)
    (tmp_path / "b.rttm").write_text(
        "SPEAKER b 1 0.0 1.0 <NA> <NA> SPEAKER_00 <NA> <NA>\n"
        "SPEAKER b 1 1.0 1.0 <NA> <NA> SPEAKER_01 <NA> <NA>\n"
    )
    (tmp_path / "c.rttm").write_text(
        "SPEAKER c 1 0.0 1.0 <NA> <NA> SPEAKER_00 <NA> <NA>\n"
    )

    result = corpora.prepare_callhome_local(tmp_path)
    assert result["license"].startswith("LDC")
    by_uri = {f["uri"]: f for f in result["files"]}
    assert set(by_uri) == {"a", "b"}  # "c" has no matching audio, skipped
    assert by_uri["a"]["num_speakers"] == 1
    assert by_uri["b"]["num_speakers"] == 2
    assert by_uri["b"]["audio_path"].endswith("b.sph")


def test_textgrid_to_segments_skips_blank_intervals(tmp_path):
    textgrid = pytest.importorskip("textgrid")

    tg = textgrid.TextGrid(minTime=0.0, maxTime=3.0)
    tier = textgrid.IntervalTier(name="spk1", minTime=0.0, maxTime=3.0)
    tier.add(0.0, 1.0, "")  # silence: dropped
    tier.add(1.0, 3.0, "hello")  # speech: kept
    tg.append(tier)

    tg_path = tmp_path / "sample.TextGrid"
    tg.write(str(tg_path))

    segments = corpora.textgrid_to_segments(tg_path)
    assert len(segments) == 1
    assert segments[0].speaker == "spk1"
    assert segments[0].start == pytest.approx(1.0)
    assert segments[0].end == pytest.approx(3.0)


def test_textgrid_to_segments_multiple_tiers_are_distinct_speakers(tmp_path):
    textgrid = pytest.importorskip("textgrid")

    tg = textgrid.TextGrid(minTime=0.0, maxTime=4.0)
    tier_a = textgrid.IntervalTier(name="spk1", minTime=0.0, maxTime=4.0)
    tier_a.add(0.0, 2.0, "ni hao")
    tier_a.add(2.0, 4.0, "")
    tier_b = textgrid.IntervalTier(name="spk2", minTime=0.0, maxTime=4.0)
    tier_b.add(0.0, 2.0, "")
    tier_b.add(2.0, 4.0, "zai jian")
    tg.append(tier_a)
    tg.append(tier_b)

    tg_path = tmp_path / "sample2.TextGrid"
    tg.write(str(tg_path))

    segments = corpora.textgrid_to_segments(tg_path)
    by_speaker = {s.speaker: (s.start, s.end) for s in segments}
    assert by_speaker == {"spk1": (0.0, 2.0), "spk2": (2.0, 4.0)}


def test_main_dispatches_preparers_and_writes_manifest(tmp_path, monkeypatch):
    fake_result = {
        "license": "CC BY 4.0",
        "license_url": "http://example/license",
        "source": "http://example/audio",
        "num_files": 1,
        "total_audio_bytes": 123,
        "files": [
            {
                "uri": "u",
                "audio_path": "a",
                "rttm_path": "r",
                "uem": None,
                "num_speakers": 2,
            }
        ],
    }
    monkeypatch.setitem(
        corpora.PREPARERS, "voxconverse_test", lambda cache_dir, session: fake_result
    )

    code = corpora.main(
        [
            "--cache-dir",
            str(tmp_path),
            "--corpora",
            "voxconverse_test",
        ]
    )
    assert code == 0
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest["corpora"]["voxconverse_test"] == fake_result


def test_main_rejects_unknown_corpus(tmp_path):
    with pytest.raises(SystemExit):
        corpora.main(["--cache-dir", str(tmp_path), "--corpora", "not_a_real_corpus"])


def test_first_channel_wav_keeps_channel_zero(tmp_path):
    soundfile = pytest.importorskip("soundfile")
    np = pytest.importorskip("numpy")
    rate = corpora.AISHELL4_SAMPLE_RATE
    frames = rate // 2 + 17
    array = np.stack(
        [np.linspace(-0.5, 0.5, frames), np.full(frames, 0.25), np.zeros(frames)],
        axis=1,
    )
    source = tmp_path / "array.flac"
    soundfile.write(str(source), array, rate, subtype="PCM_16")
    target = tmp_path / "mono.wav"
    # A small block size makes the conversion cross block boundaries.
    corpora.first_channel_wav(source, target, block_frames=1000)
    mono, mono_rate = soundfile.read(str(target))
    assert target.read_bytes()[:4] == b"RIFF"
    assert mono_rate == rate and mono.ndim == 1 and len(mono) == frames
    assert np.max(np.abs(mono - array[:, 0])) < 1e-3
    assert not (tmp_path / "mono.partial.wav").exists()


def test_first_channel_wav_rejects_other_rates(tmp_path):
    soundfile = pytest.importorskip("soundfile")
    np = pytest.importorskip("numpy")
    source = tmp_path / "array.flac"
    soundfile.write(str(source), np.zeros((800, 2)), 8000, subtype="PCM_16")
    with pytest.raises(ValueError):
        corpora.first_channel_wav(source, tmp_path / "mono.wav")
