# Speaker diarization qualification harness

Step 1 of the runtime plan in `docs/design/audio/speaker-diarization.md`
("Runtime plan" and "Post-processing defaults"): a DER/JER qualification
harness, built before Nemotron 3 Diarization replaces CAM++, so the switch
is measured rather than assumed.

A small uv project (`pyproject.toml` in this directory), independent of the
Zig build. Install:

```sh
cd zig/pkg/inference/scripts/diarization
uv sync                       # score.py/corpora.py/run.py/tune.py + tests
uv sync --extra transformers  # also the nvidia/Nemotron-3-Diarization reference system
uv sync --extra multilingual  # also AISHELL-4 TextGrid -> RTTM conversion
```

Run the unit tests (no network, no model, no audio downloads):

```sh
uv run pytest -q
```

## Files

- `score.py`: DER and JER from RTTM hypothesis vs. reference, with an
  optional UEM, at any collar (default 0.25 s and 0 s), overlap scored by
  default. Implemented directly with numpy/scipy (Hungarian assignment for
  the optimal speaker mapping), not pyannote.metrics. See its module
  docstring for the exact definitions, and `test_score.py` for the
  hand-derived cases (missed speech, false alarm, confusion, collar removal,
  overlapping speakers, UEM restriction) that pin the math down.
- `postprocess.py`: turns saved per-frame, per-speaker-slot activity
  probabilities into speaker spans via hysteresis (onset/offset thresholds),
  padding, and minimum speech/silence durations — the "Post-processing
  defaults" step of the design doc. Used by `tune.py`'s grid search.
- `systems.py`: the three systems `run.py` can drive —
  `antfly` (shells out to the `antfly-inference` CLI contract below),
  `transformers` (the `nvidia/Nemotron-3-Diarization` Hugging Face
  reference implementation), and `cam_baseline` (the current CAM++
  media-pass path via a running Antfly inference server's `/chunk`
  `kind: diarize` output).
- `corpora.py`: downloads/prepares eval corpora into
  `~/.cache/antfly/diarization-corpora/manifest.json` (never `/tmp`, never
  the repo).
- `run.py`: runs one system over one manifest corpus, writes a per-file RTTM
  under `<out-dir>/rttm/` plus `<out-dir>/report.json` (DER/JER at each
  collar, the missed/false-alarm/confusion split, real-time factor,
  per-reference-speaker-count-bucket numbers, and how often
  `speakers_saturated` fires).
- `tune.py`: grid-searches `postprocess.py`'s thresholds/padding/durations on
  a dev split's saved frame probabilities for one latency profile, then
  reports only the eval split's numbers with the dev-selected config.

## The antfly CLI contract

`run.py`'s `antfly` system and `tune.py`'s probs generation assume:

```
antfly-inference diarize <audio-file> --model <model-dir> \
    [--backend native|metal|cuda] \
    [--profile offline|low_latency|very_low_latency|ultra_low_latency] \
    --format rttm|json|probs [--output <path>]
```

- `--format rttm`: RTTM lines on stdout
  (`SPEAKER <uri> 1 <start> <dur> <NA> <NA> SPEAKER_NN <NA> <NA>`).
- `--format json`: a single JSON object on stdout —
  `{"speakers_saturated": bool, "segments": [{"start": s, "end": s, "speaker": "SPEAKER_00"}], "audio_seconds": x, "timing_ms": {...}}`.
  This is what `AntflySystem.run()` in `systems.py` parses.
- `--format probs --output <path>`: writes a `[frames, 8]` `.npy` of raw
  per-speaker-slot activity at 10 ms frames to `<path>`, with no
  post-processing applied; this is what `tune.py` grid-searches over.

That binary is being built in parallel with this harness; `systems.py` and
`tune.py` are tested against a fake executable (`test_systems.py`,
`test_run.py`) rather than the real one. Point `--antfly-inference` at the
real binary once it exists.

## Downloading corpora

```sh
uv run python corpora.py --corpora voxconverse_test,voxconverse_dev,ami_sdm_test,ami_sdm_dev -v
uv run --extra multilingual python corpora.py --corpora aishell4_test -v   # ~5.2 GB, optional
uv run python corpora.py --callhome-dir /path/to/local/callhome --corpora ""  # LDC-licensed; never downloaded
```

Everything lands under `~/.cache/antfly/diarization-corpora/`, with a
`manifest.json` recording each corpus's license, source URL, file count,
total audio bytes, and per-file `{uri, audio_path, rttm_path, uem,
num_speakers}` entries. Downloads are resumable (HTTP Range) and
size/SHA-256 verified via a `.complete.json` sidecar next to each file, so a
rerun after a partial failure only fetches what's missing.

Corpora and licenses:

| Corpus | Split | License | Source |
|---|---|---|---|
| VoxConverse | test (232 files), dev (216 files) | CC BY 4.0 | Audio: KAIST mirror (the official `robots.ox.ac.uk` host now requires a form-gated password). RTTM: `github.com/joonson/voxconverse` |
| AMI (SDM, `Array1-01`) | test (16 meetings), dev | CC BY 4.0 (see `AMI_LICENSE_NOTE` in `corpora.py`: the corpus's own `license.shtml` page still has stale pre-2017 non-commercial text alongside the current CC BY 4.0 statement — the 2017 relicense notice is authoritative) | Audio: `groups.inf.ed.ac.uk/ami/AMICorpusMirror`. "only_words" RTTM/UEM and split lists: `github.com/pyannote/AMI-diarization-setup` |
| AISHELL-4 (multilingual, Mandarin) | test | CC BY-SA 4.0 | OpenSLR SLR111. Ships Praat TextGrid, not RTTM; `corpora.py:textgrid_to_segments` converts it. The 8-channel array FLAC is written once as mono WAV of the first channel (`corpora.py:first_channel_wav`). Two archive sessions are known-bad and skipped (`AISHELL4_BAD_SESSIONS`, matching lhotse's recipe) |
| CALLHOME | — | LDC User Agreement; **never downloaded** | `--callhome-dir` indexes an existing local copy; you must already have `<uri>.rttm` next to `<uri>.wav`/`.sph` — this harness does not convert CALLHOME's own transcript format |

The `groups.inf.ed.ac.uk` AMI host blocks requests with an empty/curl-style
`User-Agent` (403); `requests`'s default `python-requests/<version>` UA
works, so `corpora.py` needs no extra configuration, but a bare `curl`
without `-A` will fail against it.

## Running a system

```sh
uv run python run.py \
    --manifest ~/.cache/antfly/diarization-corpora/manifest.json \
    --corpus voxconverse_test \
    --system transformers --model nvidia/Nemotron-3-Diarization --device cpu \
    --out-dir /path/to/results/transformers_voxconverse_test
```

```sh
uv run python run.py \
    --manifest ~/.cache/antfly/diarization-corpora/manifest.json \
    --corpus ami_sdm_test \
    --system antfly --model nvidia/Nemotron-3-Diarization \
    --antfly-inference /path/to/antfly-inference --backend metal --profile offline \
    --out-dir /path/to/results/antfly_ami_sdm_test
```

```sh
uv run python run.py \
    --manifest ~/.cache/antfly/diarization-corpora/manifest.json \
    --corpus voxconverse_test \
    --system cam_baseline \
    --model csukuangfj/speaker-embedding-models:3dspeaker_speech_campplus_sv_en_voxceleb_16k.onnx \
    --server-url http://localhost:8090/ai/v1 \
    --out-dir /path/to/results/cam_baseline_voxconverse_test
```

The server URL includes the `/ai/v1` API prefix. Each file is posted whole as
base64, so start the server with a body limit above the largest recording
(`antfly-inference run --http-max-body-mb 1024`; the default is 10 MiB).

`--limit N` runs only the first N manifest files — useful for a smoke test,
or for the documented fixed subset when a full corpus run would take more
than about two hours (CPU/MPS `transformers` runs on the full 40+ hour
VoxConverse test set, in particular, should expect to need this).

`report.json` under `--out-dir` has `collars` (keyed by collar value, each
with `der`, `jer`, the missed/false-alarm/confusion split, and
`by_speaker_count` for the 1-4/5-8/9+ buckets), `real_time_factor`
(audio seconds / wall seconds, mean and median), `speakers_saturated` (rate
over files with at most 8 reference speakers), and `per_file`/`errors` for
per-file detail, including any file the system failed on (one failure does
not abort the run).

## Tuning post-processing

```sh
uv run python tune.py \
    --manifest ~/.cache/antfly/diarization-corpora/manifest.json \
    --dev-corpus voxconverse_dev --dev-probs-dir /path/to/dev_probs \
    --eval-corpus voxconverse_test --eval-probs-dir /path/to/eval_probs \
    --profile offline \
    --out /path/to/results/tuned_offline.json
```

`<split>-probs-dir` must contain one `<uri>.npy` per manifest file entry
(from the antfly or transformers system's `--format probs` /
`frame_probabilities()` output) — tuning never re-runs the model. The grid
search picks the onset/offset/padding/min-duration configuration minimizing
DER on the dev split at `--selection-collar` (default 0.25 s), then reports
`report.json` for the eval split only, under that one config, so the
reported numbers are not the ones the search optimized against.

## Scoring directly

```sh
uv run python score.py --ref ref.rttm --hyp hyp.rttm --uem file.uem \
    --collars 0.25,0.0 --json report.json
```

## Where results go

This harness writes nowhere inside the repo by default: point `--out-dir`
(run.py) and `--out` (tune.py) at a results directory outside the worktree
(e.g. under your own notes or `~/.cache/antfly/diarization-results/`) so
qualification runs don't get committed as data files. Only the scripts, the
tests, and this README belong in version control.
