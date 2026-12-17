# Speaker diarization

Which local speaker model Antfly supports as tier one, and how speaker
detection fits transcription, enrichment, the media pass, video and dictation.
Status: proposal, 2026-12-10, written against origin/main `71fe7540a6`.

## Decision

- **One local diarizer.** Adopt NVIDIA Nemotron 3 Diarization
  (`nvidia/Nemotron-3-Diarization`) as the only local diarizer.
- **Remove CAM++ entirely:** the 3D-Speaker CAM++ model, its fbank front end,
  both clustering paths, its configuration fields, tests and documentation.
  Speaker diarization is unreleased, so the API changes below are free to
  break the current shapes.
- **One timeline.** Every surface reads one per-source speaker timeline
  produced by the diarizer, so labels don't depend on which speech recognizer
  produced the words.
- **Measure first.** Before CAM++ is deleted, Antfly needs a diarization error
  rate (DER) qualification harness and one recorded CAM++ baseline run. Today
  the repository contains no diarization accuracy numbers at all.

## Current state

This is what the design replaces.

### Model and runtime

The only speaker model is CAM++
(`csukuangfj/speaker-embedding-models:3dspeaker_speech_campplus_sv_en_voxceleb_16k.onnx`,
`zig/lib/chunker/src/diarization.zig` `default_model` and
`zig/pkg/inference/src/pipelines/speaker_embedding.zig` `default_model_ref`).
It produces 512-dimensional embeddings from 80-bin Kaldi fbank features of
16 kHz audio.

It runs only through the imported-ONNX session on the native CPU backend:

- The Metal capability check declines the dilated convolutions it uses
  (`graph/metal_capabilities.zig`: "Dilated kernels are expanded by the host
  interpreter only").
- The importer folds `Shape` nodes for one declared length, so every
  embedding is computed over a fixed 3 s window (`dim_overrides` in
  `speaker_embedding.zig`).

The model is pulled explicitly with `antfly inference pull <ref>`. It is not
listed in `docs/guides/supported-models.mdx` or the Antfarm catalog. When it is
missing, diarization fails with `SPEAKER_MODEL_UNAVAILABLE` and does not
return an unlabelled transcript.

### Two clustering paths

Transcript diarization (`/read`, transcriber enrichment) uses
`diarizeSegmentsAlloc` in `speaker_embedding.zig`:

- It takes 3 s windows every 1.5 s, keeping only windows that overlap
  transcript phrases. The cap is `max_windows = 2048`, roughly 51 minutes;
  beyond that the hop doubles.
- It clusters the windows with average linkage over cosine similarity at
  `default_similarity_threshold = 0.45`.
- Each word takes the label of the window whose centre is nearest. Isolated
  single-word flips are smoothed, and phrases are split where the speaker
  changes.

Media-pass diarization (`/chunk` outputs) uses the online `Registry` in
`zig/lib/chunker/src/diarization.zig` (`antfly-speaker-timeline-v1`):

- It runs on the same 3 s / 1.5 s grid, with an RMS gate (`min_rms = 0.01`)
  as its only speech detector.
- Each speaker is an exponential-moving-average centroid, with a cap of 64
  speakers (`max_speakers`).
- `similarity_threshold = 0.45` and `ambiguity_margin = 0.03` decide
  assignment. Windows that are ambiguous, or that would exceed the speaker
  limit, stay unassigned. Speakers are never merged or renumbered.

Supporting state for the media pass lives in `zig/pkg/inference/src/pipelines/`:

- `media_speaker_state.zig`: checksummed checkpoints of centroids, spans and
  the window cursor.
- `media_speaker_timeline.zig`: a copy-on-write span timeline with prefix
  digests.
- `media_speaker_flights.zig`: coalesces concurrent builds of the same source.
- `speaker_model_cache.zig`: leased embedder generations.
- `speaker_revision_cache.zig`: the model file's SHA-256, which enters recipe
  identity.

### Gaps

- **One CPU-only, fixed-window model.** Windows that straddle a turn score
  about 0.6 against both voices, which is why centroid clustering merged
  speakers.
- **Two clustering paths** with different behaviour for the same recording.
- **Overlapping speech is not handled.** Every window gets at most one label;
  `docs/design/declarative-document-models.md` states that qualification
  "does not establish robustness for ... overlapping speakers".
- **The only speech detector is an RMS gate,** which treats loud music and
  noise as speech. Silero VAD (`pipelines/silero_vad.zig`) is used only for
  streaming transcription, dictation endpointing and long-transcription split
  points.
- **Turn boundaries are coarse,** at the 1.5 s grid resolution, which
  `docs/guides/media-pass.mdx` acknowledges.
- **No speaker-count hint on transcripts.** Only the media pass exposes
  `max_speakers`.
- **No accuracy or speed measurements.** No DER, JER or speed numbers exist.
  The only figure is "roughly a tenth of a second per phrase on CPU"
  (`docs/guides/transcription.mdx`). The one e2e test,
  `test_whisper_tiny_diarizes_two_speakers`, concatenates two voices and
  expects two labels.
- **Whisper is the only local recognizer with speaker labels.**
  - Gemma 4 audio rejects diarization (`transcription.mdx` backend table).
  - Parakeet (merged in `71fe7540a6`, `docs/design/audio/parakeet-runtime.md`)
    is wired only to the CLI and WASM, not the server.
- **Video can't be cut at speaker turns when a video model sets the
  boundaries.**
  - When the boundary target consumes audio (a transcriber or an audio
    embedder), the server sets `audio_boundary` (`server.zig`, from
    `uses_audio`), and a video takes the soundtrack path
    (`media_chunking.zig` `readSource` and `movie`). Speaker turns work there,
    but no test covers a video source: the only speaker-turn test uses WAV.
  - When the boundary is a video model (EmbeddingGemma 2 video windows, Gemma
    4 video), `audio_speaker_turns` is rejected with `InvalidChunkPolicy`
    (`Runner.init` in `media_chunking.zig`). The speaker timeline is still
    computed for those windows (`SpeakerAnalysis.ensure_video`), but only as
    annotations.
  - `docs/plans/model-aware-media-chunking.md` sets the rule that video does
    not implicitly consume its audio track.
- **Inconsistent API shapes.**
  - Speaker labels are strings in some places (`SPEAKER_NN`) and either
    strings or integers in others: chunk `_speaker` accepts both in
    `specs/openapi/antfly/metadata.yaml`, and spans use `speaker_index`.
  - Diarization is enabled with `diarization: bool` in some places and
    `diarize: bool` plus a `diarization` object in others.
  - `speaker_scope` exists only to distinguish older receipts that numbered
    speakers per window.
- **`/dictate` can return speaker labels it cannot request.** It returns
  `DictationSegment.speaker`, but the request schema has no `diarization`
  field.
- **No cross-recording identity.** `media-pass.mdx` and `transcription.mdx`
  both state that labels do not identify people across recordings.

### Hosted providers

Configured in `zig/lib/transcribing/src/mod.zig`:

| Provider | Diarization |
|---|---|
| Vertex | Supported, with a hardcoded `minSpeakerCount = 1`, `maxSpeakerCount = 6`; labels renumbered to `SPEAKER_NN`. The only hosted provider `/read` accepts it for. |
| OpenAI | Rejected (`whisper-1`); `gpt-4o-transcribe-diarize` is not supported. |
| Cloudflare | Rejected. |
| Apple | Rejected. |
| antfly (remote Antfly inference) | Passes the flag through. |

### Gap coverage

| Gap | Resolution | Section |
|---|---|---|
| One CPU-only, fixed-window model | Nemotron 3 on native, Metal, CUDA and WASM; CAM++ deleted; dilated `Conv` on Metal fixed regardless | [Runtime plan](#runtime-plan), [Removing CAM++](#removing-cam), [Dilated convolution on Metal](#dilated-convolution-on-metal) |
| Two clustering paths | One per-source timeline that every surface reads | [One speaker timeline per source](#one-speaker-timeline-per-source) |
| Overlapping speech | Overlapping spans; `speakers` on segments, `_speakers` on chunks | [Word attribution](#word-attribution), [API](#api-and-user-experience) |
| RMS gate as speech detector | The diarizer's own per-speaker activity | [Speech detection](#speech-detection) |
| Coarse boundaries | 10 ms activity frames | [One speaker timeline per source](#one-speaker-timeline-per-source) |
| No speaker-count hint on transcripts | `max_speakers` in the one shared config | [API](#api-and-user-experience) |
| No DER numbers | Qualification harness before CAM++ is deleted | [Runtime plan](#runtime-plan) |
| Only Whisper gets labels | Labels come from the timeline, independent of the recognizer; Parakeet served | [One speaker timeline per source](#one-speaker-timeline-per-source) |
| Video can't be cut at turns with a video boundary | Video windows snap to speaker turns within model limits; tests for the soundtrack path | [Video](#video) |
| Inconsistent API shapes | One `DiarizationConfig`, string labels everywhere, no legacy markers | [API](#api-and-user-experience) |
| `/dictate` can't request labels | `diarization` on dictation and transcription-session requests; labels on final segments only | [Dictation](#dictation) |
| No cross-recording identity | Out of scope: needs its own speaker-verification model | [Speaker identity](#speaker-identity) |

## Candidates

Published DER numbers use different scoring setups (with or without a collar,
oracle or estimated speaker count), so comparisons across sources are
directional only.

| Model | Shape | Speakers | Speed | Accuracy | License |
|---|---|---|---|---|---|
| **Nemotron 3 Diarization** | End to end; 31-layer RoPE Transformer, 100M parameters, `[T, 8]` per-speaker activity every 10 ms | 8, overlap native | RTFx 1340 eager, 4385 compiled (batch 1, offline profile, NVIDIA) | DIHARD III full 12.73, CALLHOME part 2 9.10 (NVIDIA); 14.72 on Voice Arena's Diarization-Bench, ranked first; Soniqo English 10.31 at a 0.25 s collar | OpenMDW-1.1, commercial use allowed |
| Streaming Sortformer 4spk v2.1 | End to end; 17-layer FastConformer plus 18-layer Transformer, 117M parameters, 80 ms frames | 4 | ~214× real time | Strong on telephone calls (CALLHOME-de 8.98); misses speech in meetings (AMI 23.03, of which 20.52 is missed speech); Soniqo English 13.81 | NVIDIA Open Model License |
| pyannote community-1 | Segmentation (SincNet plus LSTM), WeSpeaker embeddings, VBx clustering | Any | ~31 s per audio hour on an H100; ~1.2× audio length on a laptop CPU | AISHELL-4 11.7, VoxConverse 11.2; better than Sortformer v2 on meetings | CC-BY-4.0 |
| DiariZen (WavLM-large) | Segmentation over a WavLM encoder plus clustering | Any | ~20× real time, the slowest measured | Best open-source DER in the cross-model benchmark | Non-commercial weights |
| CAM++ (current, removed) | Embeddings plus Antfly clustering | 64 (online) | Not measured | Not measured | Apache-2.0 (3D-Speaker) |

Why Nemotron 3:

- **It is the only option that is fast and accurate without a 4-speaker
  cap.** Sortformer v2.1 is as fast but tops out at four speakers and is
  conservative on meeting audio. community-1 handles any number of speakers
  but needs three components, including an LSTM segmenter our ONNX importer
  cannot load (the same reason Silero has a hand-written evaluator).
  DiariZen's license rules it out.
- **One network replaces the hand-built pipeline.** There is no embedding
  window, no similarity threshold, no speaker-count estimate and no centroid
  that can never be merged. Overlap is a first-class output.
- **Its output numbering already matches our labels.** Speakers are numbered
  by arrival order, which is how `SPEAKER_NN` is assigned today.
- **One model covers both offline and live use.** It has an offline profile
  (30.4 s latency) and three low-latency profiles (1.04, 0.64 and 0.32 s)
  with an arrival-order speaker cache, so one model serves batch ingestion
  and dictation.
- **It loads like Parakeet.** The checkpoint ships in the Hugging Face
  `transformers` layout (`AutoModelForAudioFrameClassification`), the layout
  the Parakeet loader already reads. The repository also ships a Q8_0 GGUF
  with NeMo tensor names (`encoder.pre_encode.proj`, a fused `w_qkv`, ...).
  The architecture reads either layout: it detects the NeMo names and
  splits the fused QKV projection, and the Q8_0 linears stay quantized. The
  export is a quarter of the size (107 MB) and agrees with the safetensors
  checkpoint on every frame of the qualification fixture. NVIDIA's Parakeet
  GGUF exports (`parakeet-tdt-0.6b-v3.q8_0.gguf`) use NeMo names too and load
  through a name map. The default reference stays
  `nvidia/Nemotron-3-Diarization:safetensors` (alias
  `nemotron-3-diarization`).

Caveats:

- **Encoder reuse is limited.** Nemotron 3's encoder is a RoPE Transformer,
  not FastConformer, so it reuses less of
  `zig/pkg/inference/src/architectures/parakeet.zig` than Sortformer v2.1
  would. The log-mel front end (`pipelines/parakeet_features.zig`, subject to
  confirming the processor config), stride-8 subsampling, and the RoPE
  attention already used by the generators carry over.
- **The headline accuracy numbers come from NVIDIA.** Independent results
  (Voice Arena, Soniqo) agree in direction but cover few datasets.
  Qualification must confirm them on our own harness.
- **Eight speakers is a hard limit.** DIHARD III 5–9 speaker recordings score
  27.58 DER versus 9.13 for 1–4. See [More than eight speakers](#more-than-eight-speakers).

If Nemotron 3 fails qualification, the fallback is Streaming Sortformer v2.1,
not CAM++. It has the same output shape (frame activities in arrival order),
so nothing above the model changes.

Streaming Sortformer is supported alongside Nemotron 3
(`architectures/sortformer.zig`): v2 from NVIDIA's GGUF, v2.1 from
`scripts/sortformer/export_gguf.py`. The offline v1 normalizes features over
the whole recording, which streaming analysis cannot, and is not supported. Its FastConformer is Parakeet's encoder,
split into subsampling (the cached embedding) and layers (the step), reading
the checkpoint through a renaming tensor store. Three differences from
Nemotron 3 live in the shared pipeline:

- Logits come at 80 ms and are repeated to the 10 ms timeline; pooling
  recovers them exactly.
- There is no learned silence embedding. The speaker cache keeps NeMo's
  running mean of popped frames whose probabilities sum below
  `sil_threshold`.
- The subsampler reads 7 feature frames past each side of a group, so the
  live analyzer embeds with one group of context on each side and holds the
  last group until the next push. Streaming is then exact against one pass.

NeMo pre-encodes each streaming chunk from that chunk's features alone, so
its embeddings near chunk edges see zero padding where Antfly's see the real
neighbours. Given the same exact embeddings, NeMo and Antfly agree to 1e-5
(F32) in every profile. Against NeMo as published, v2 agreed on every frame
decision of the test clips and v2.1 at low latency differed on 1.5% of one
clip's decisions.

## Design

### One speaker timeline per source

The diarizer runs once per source and recipe:

1. It emits frame activities: `[T, 8]` probabilities at 10 ms.
2. Post-processing turns them into speaker spans: onset and offset
   thresholds, padding, and minimum speech and silence durations. Spans for
   different speakers may overlap.
3. The spans are stored in the existing timeline structure
   (`media_speaker_timeline.zig`, using `Span` and `Timeline` from
   `lib/chunker/src/diarization.zig`), whose span type gains overlap.

Every consumer reads that timeline:

- `/read` and transcriber enrichment label words and phrases from it.
- Media-pass `diarize` outputs return it as `speaker_spans`.
- Media-pass transcription with diarization enabled labels transcript spans
  from it.
- `policy.audio_speaker_turns` cuts chunks at its transitions.
- Live transcription sessions and streaming `/dictate` read a streaming
  version of it.

### Post-processing defaults

Post-processing settings are tuned per latency profile and shipped with the
model, one set per profile:

1. Start from NVIDIA's published post-processing settings for each profile:
   onset and offset thresholds, onset and offset padding, and minimum speech
   and silence durations.
2. Tune them on a development split of the qualification harness, and report
   the evaluation split only.
3. Ship the tuned values as model metadata, keyed by profile, so a new model
   revision brings its own defaults.

The profiles see different amounts of right context: 30.4 s offline versus
0.32–1.04 s live. One shared set would be wrong for at least one of them.

None of these settings is public API. A single threshold can't express
hysteresis plus smoothing, and users would be tuning against a model they
can't see. If a real need appears, adding a field later is compatible;
removing one isn't.

Speaker labels therefore don't depend on the recognizer. Whisper, Parakeet
and Gemma transcripts all get them, and a Gemma media-pass target keeps the
labels it already gets today.

### Long recordings and checkpoints

Offline processing uses the model's chunked inference with its speaker cache,
so identities stay stable across the whole recording without a length limit.

Audio is read the same way, so memory doesn't grow with the recording either.
`speaker_analysis.Analyzer` takes a step of spectrogram frames at a time.
`speaker_analysis.readStep` reads just the source audio that step needs from
a `media_chunking_audio.Provider`:

- WAV by byte range;
- compressed formats through the streaming decoder;
- formats with no streaming decoder decoded whole.

It then resamples that window to 16 kHz exactly as a whole-recording
`copyOrResample` would. The server's media pass and `antfly-inference
diarize` both run this loop. The CLI maps its input file instead of reading
it. Streamed probabilities equal a whole-recording pass exactly.

A media-pass checkpoint (`media_speaker_state.zig`) stores the speaker cache,
the FIFO state and the sample cursor instead of CAM++ centroids. The snapshot
encoding gets a new format version with no reader for the old one, since no
released data uses it. The checkpoint key (source, version, model revision,
config, sample rate) is unchanged, and the diarizer's revision enters recipe
identity the same way `speaker_model_revision` does now.

### Speech detection

The diarizer's per-speaker activity is the speech detector. Silence is the
absence of activity in every slot, so diarization runs neither Silero nor an
energy gate. Silero keeps its current jobs in streaming transcription,
dictation endpointing and long-transcription split points.

### Word attribution

Each word or phrase is attributed to the speaker with the greatest summed
activity over its own time span. This replaces the nearest-window-centre rule.
At 10 ms resolution, turn changes land within a word rather than within
1.5 s.

When two speakers are both above threshold for a substantial part of a
phrase, the phrase carries both: `speaker` is the dominant speaker, and
`speakers` lists everyone who spoke during the phrase.

Words come from the recognizer's word timestamps: Whisper timestamps, Parakeet
TDT durations, or provider offsets. Recognizers that return no alignment
(Gemma) get phrase-level attribution only.

### More than eight speakers

Eight is a hard limit and there is no fallback model:

- `max_speakers` accepts 1 to 8.
- The streaming speaker cache holds eight speakers for the whole recording.
  A ninth voice, even one arriving an hour in after others have left, is
  attributed to an existing slot, not to a new speaker.
- The documentation states the limit and says recordings with more speakers
  (panels, large meetings, call-centre queues concatenated into one file)
  get merged labels.
- **Saturation is reported, not treated as an error.** When all eight slots
  received speech, the result carries `speakers_saturated: true`. It appears
  in `/read` metadata, in the media-pass output result, and in the speaker
  coverage counts. Callers and Antfarm can then say "this recording may have
  more than 8 speakers; labels may be merged" instead of failing silently.
  Qualification measures how often it fires on 1–8 speaker recordings.
- Qualification reports 5–8 and 9+ speaker subsets separately, so the cost
  is measured rather than assumed.

If the limit turns out to matter in practice, the fix is a newer diarizer
with more slots, not a second clustering pipeline.

### Speaker identity

Labels identify voices only within one recording, and the documentation keeps
saying so. Recognising a person across recordings needs a model trained for
speaker verification. The diarizer's internal speaker-cache states are not
trained for that and must not be reused as voice prints.

Cross-recording identity is out of scope for this design. When it is
designed, it needs its own model choice and qualification (same speaker,
different recordings) and its own privacy design, because voice prints are
biometric data (`docs/design/table-privacy.md`).

## Removing CAM++

Delete:

- `zig/pkg/inference/src/pipelines/speaker_embedding.zig` and
  `speaker_embedding_test_reference.zig`: the fbank front end, the CAM++
  embedder, batch clustering, and transcript labelling. Word attribution is
  rewritten against the timeline.
- From `zig/lib/chunker/src/diarization.zig`: `default_model`, `Config` and
  `Registry`. `Span` and `Timeline` stay, and `Span` gains overlap. The
  algorithm string changes from `antfly-speaker-timeline-v1`.
- `resolveChunkSpeakerPath` in `server.zig`, with its rule that a speaker
  model must be an explicit `.onnx` variant, and the server's CAM++ test
  fixtures.
- The `Registry` size term in `media_index_cache.zig`.
- `SPEAKER_MODEL` in `zig/e2e/inference/models.py` and the tests built on it
  (`test_transcribe.py`, `test_model_helpers.py`).
  `test_whisper_tiny_diarizes_two_speakers` is rewritten against Nemotron 3.
- The CAM++ sections of `docs/guides/transcription.mdx` and
  `docs/guides/media-pass.mdx`.
- CAM++ references in `zig/pkg/antfly/src/api/indexes.zig`,
  `public_index_contract.zig` and `long_transcription.zig`.

Generalise rather than delete:

- `speaker_model_cache.zig`: leased generations of the diarizer instead of
  the embedder.
- `speaker_revision_cache.zig`: revision of a checkpoint directory (config
  plus weights) instead of a single ONNX file.
- `media_speaker_state.zig`: new snapshot contents, as above.
- `media_speaker_flights.zig`: unchanged.

Keep: the ONNX importer fixes CAM++ exposed (dilated `Conv`, `keepdims=0`,
non-global `AveragePool`, the `broadcast_in_dim` fix). They are general and
other models rely on them.

### Dilated convolution on Metal

This is an engine fix that doesn't depend on CAM++ or this design.

- **The gap.** Imported ONNX graphs with a dilated `Conv` can't run on
  Metal: `metal_capabilities.zig` declines them ("Dilated kernels are
  expanded by the host interpreter only"), and `metal_partition_executor.zig`
  returns null for them. Any such model falls back to the host interpreter
  for those nodes, which splits the graph and copies activations off the GPU.
  Dilated 1-D and 2-D convolutions are common in audio models (TDNN and
  ECAPA-style speaker models, WaveNet-style vocoders) and in segmentation
  models.
- **Other backends.** Imported graphs on CUDA go through PJRT, which passes
  dilations through (`pjrt_compiler.zig`). The hand-written cuDNN module
  (`ops/cuda/cudnn_conv.zig`) hardcodes dilation to 1, but no imported graph
  uses it.
- **The fix.** Implement dilation in the Metal convolution kernels and lift
  the capability check. The fix is done when it matches the host interpreter
  on dilated 1-D and 2-D convolutions with stride, padding and groups, and
  stays correct under load (see the identity-cache and skip-barrier traps
  recorded for Metal).

## API and user experience

Breaking changes are allowed, so the goal is one shape everywhere.

### One `DiarizationConfig`

Every surface that can diarize takes the same object:

```yaml
DiarizationConfig:
  type: object
  properties:
    model:          # registry reference; defaults to nvidia/Nemotron-3-Diarization
      type: string
    model_identity: # optional SHA-256 pin of the model revision
      type: string
    max_speakers:
      type: integer
      minimum: 1
      maximum: 8
```

- **Presence enables diarization.** `"diarization": {}` turns it on with
  defaults, and omitting it turns it off.
- **It replaces every older form:** `diarization: bool` on `/read`, on
  `STTRequest` (`specs/openapi/antfly/audio.yaml`) and on
  `TranscriberEnrichmentConfig` (`specs/openapi/antfly/indexes.yaml`); the
  `diarize: bool` shorthand on transcription targets; and
  `ChunkDiarizationConfig` (`specs/openapi/shared/chunking.yaml`).
- **The CAM++ fields are removed:** `similarity_threshold`,
  `ambiguity_margin` and `min_rms`.
- **No threshold or smoothing fields.** They are model metadata, tuned per
  profile ([Post-processing defaults](#post-processing-defaults)).
- **No `min_speakers` or exact `num_speakers`.** Nemotron 3 can't be forced
  to find a given number of speakers, and a count that the model then ignores
  would mislead users.
- **A flat object, declared inline.** It deliberately avoids `oneOf` /
  `allOf`. oapi-codegen turns those into union marshalers that write every
  field, which ships zero values from minimal configs.

### Labels

- **One label form everywhere:** the string `SPEAKER_NN`, numbered by first
  appearance. That applies to `/read` segments, transcript units, `_speaker`
  on chunks, and media-pass spans.
- **Media-pass spans change shape.** `ChunkSpeakerSpan.speaker_index`,
  `ChunkTranscriptSpan.speaker_index` and `ChunkCoordinates.speaker_index`
  become `speaker`, holding that string.
- **`_speaker` accepts only `^SPEAKER_[0-9]{1,3}$`.** The integer alternative
  in `metadata.yaml` goes.
- **`speaker_scope` is removed.** Speaker numbering is always source-scoped,
  and no older receipts exist to distinguish.
- **Overlap:** `speakers` on segments and `_speakers` on chunks list everyone
  who spoke, ordered by speaking time.

### Transcription and `/read`

- `diarization: DiarizationConfig` on the request.
- Output: `segments[].speaker`, `segments[].speakers` for overlapped phrases,
  and the top-level `speakers` list.
- Diarization no longer requires Whisper: Parakeet and Gemma transcripts get
  labels from the timeline. Gemma gets phrase-level labels only, as above.
- `AudioReadCapabilities.diarization` reports the timeline backend, not the
  recognizer.
- `SPEAKER_MODEL_UNAVAILABLE` stays: a request asking for diarization without
  the model installed fails rather than returning unlabelled output.

### Transcriber enrichment and chunks

- `TranscriberEnrichmentConfig.diarization` becomes a `DiarizationConfig`.
- `_speaker` on a chunk stays single-valued.
- A chunk that straddles a turn, or contains overlap, gets `_speakers`. Today
  it gets nothing, so searches like "what did SPEAKER_01 say" silently miss
  it. `_speakers` is indexed as a keyword array so it works as a filter.
- The diarizer's revision enters the unit fingerprint, so enabling or
  changing diarization refreshes artifacts.

### Media pass

- `kind: diarize` targets and transcription targets take `diarization:
  DiarizationConfig`. The `diarize: bool` shorthand is removed.
- `speaker_spans` may overlap, and the documentation says so.
- `speaker_model_revision` stays and is part of recipe identity.
- `policy.audio_speaker_turns` keeps its rules (zero `overlap_ns` and
  `audio_pause_ns`) and gains video boundaries, below.

### Video

Video continues to diarize its soundtrack only. Face, lip and on-screen
speaker detection are out of scope.

**Soundtrack boundaries.** A video whose boundary target consumes audio
already takes the soundtrack path, where speaker turns work. Add tests that
run `audio_speaker_turns` over MP4 and WebM video sources and check that chunk
time ranges are original-source playback offsets. With turn boundaries at
roughly 10 ms rather than 1.5 s, those offsets are usable as seek points in a
video player.

**Video-model boundaries.** Allow `audio_speaker_turns` when the boundary
target is a video model. This does not make video consume its audio track
implicitly: the request names the diarization recipe, as it does today for an
audio embedding boundary, and the recipe enters plan identity.

Window placement changes from fixed `window_ns` / `step_ns` to the following:

1. A window closes at the first speaker transition after the model's minimum
   window length.
2. If no transition comes before the model's frame or token limit, the window
   closes at that limit.
3. Transitions closer together than the minimum window are carried to the
   next window.
4. A window that contains a carried transition, or a hard limit cut, has no
   `speaker`. Every other window carries exactly one.

The speaker timeline for a video window is already computed before the
window's frames are encoded (`SpeakerAnalysis.ensure_video`), so placing
windows at turns doesn't add a pass over the source. Optional WebM speaker
analysis keeps its current behaviour: if speaker analysis fails, only outputs
that depend on speakers degrade, and windows fall back to fixed placement for
the uncovered range, reported in the coverage failures.

**Shot boundaries.** `video_shot_cuts` adds a second boundary source for
video windows: TransNet V2 (Souček and Lokoč, 2020, MIT) shot transitions.
It runs natively on the shared `ComputeBackend` operators, so CPU, Metal and
CUDA run the same forward pass. The (2+1)D dilated convolutions become a spatial
`conv2d` with the frames as the batch, then a temporal convolution: rows
shifted by the dilation and concatenated, followed by a pointwise `conv2d`
with batch norm folded in. Average pooling is a depthwise `conv2d`, and the
dense head runs as linears. The frame-similarity bands and colour histograms
are computed on the host. The ONNX export loads directly. Against
onnxruntime, the largest difference in cut probability is 5e-7, and the test
allows 1e-3.

Placement follows the speaker-turn rules: a window closes at the first cut at
least one picture step after its start, otherwise at its limit. Combined with
turns, the earlier boundary wins. Speakers are stamped only from turns.
Analysis is incremental. 100-frame windows with a stride of 50 run only until
every boundary before the window's limit is final. Video read through an
unbuffered transport keeps fixed placement, as speaker turns do when the
soundtrack can't be analyzed.

### Dictation

Two surfaces get live speaker labels (`specs/openapi/inference/api.yaml`):

- **Transcription sessions:** `TranscriptionSessionRequest`, with `partial`
  and `final` `TranscriptionEvent`s.
- **Dictation:** `DictateRequest`, either as one response or as
  `DictationEvent`s over Server-Sent Events (`dictation.delta`, then
  `dictation.transcript`).

Both take `diarization: DiarizationConfig`. For `/dictate` this fills the
existing `DictationSegment.speaker` field, which today can't be requested.

**Labels are final, never revised.**

- `partial` events and `dictation.delta` events carry no speaker.
- A `final` event, or a segment in `dictation.transcript`, carries `speaker`
  (and `speakers` when speech overlapped).
- These are emitted only once the diarizer's right context has passed the
  segment's end, so a label never changes after it is sent. No revision
  protocol is needed.
- The added delay is small. Finals already wait for `vad.min_silence_ms`
  (600 ms by default), and the 1.04 s profile needs about 0.32 s of audio
  after the segment end (4 frames of 80 ms).

**The session holds its diarizer.** Each append re-acquires the
transcriber, but the diarizer's speaker cache and FIFO are stream state, so
a diarizing session keeps its diarizer handle and analysis for its lifetime.

**A speaker change closes the open segment,** just like silence,
`max_segment_ms` or `commit: true`. A final then never contains two speakers,
and live captions switch speaker at the right word.

**Profiles:**

- Live sessions and streaming `/dictate` use the 1.04 s profile.
- A non-streaming `/dictate` request has the whole recording, so it uses the
  offline profile.

### Hosted providers

Remote and local return the same shape:

- **antfly adapter** (`lib/transcribing`): forwards the whole
  `DiarizationConfig` and maps `speaker`, `speakers` and the top-level
  `speakers` list back.
- **Vertex:** takes `max_speakers` from the request instead of the hardcoded
  6, and keeps a minimum of 1.
- **OpenAI:** adding `gpt-4o-transcribe-diarize` is a separate decision and
  doesn't block this work.

## Runtime plan

1. **Qualification harness.**
   - Metrics: DER and JER, broken down into missed speech, false alarm and
     speaker confusion.
   - Datasets: VoxConverse, AMI (single distant microphone), CALLHOME and a
     multilingual set, scored with a 0.25 s collar and also with no collar.
   - Report the 1–4, 5–8 and 9+ speaker subsets separately, and the
     real-time factor per backend.
   - Record one run of the current CAM++ paths as the baseline before they
     are deleted.
   - Lives next to the existing qualification scripts under
     `zig/pkg/inference/scripts/`.
2. **Nemotron 3 on native CPU,** loaded from the `transformers` checkpoint
   through `ComputeBackend` operations, following the Parakeet layout
   (`models/`, `architectures/`, `pipelines/`). Verify it against the
   `transformers` reference before measuring.
3. **Timeline, API and CAM++ removal,** as one change so main never has two
   diarizers:
   - the new timeline and checkpoint format;
   - `DiarizationConfig` and the label changes;
   - word attribution;
   - the deletions listed in [Removing CAM++](#removing-cam).
4. **Metal and CUDA,** then WASM for dictation in the browser.
5. **Parakeet in the server,** making Parakeet TDT plus Nemotron 3 the
   tier-one local pair, with Whisper plus Nemotron 3 as the fallback.
6. **Video.** First, tests for speaker turns on the soundtrack path. Then
   turn-snapped windows for video-model boundaries.
7. **Live labels:** transcription sessions and `/dictate`, with segments
   closed at speaker changes.
8. **Documentation:**
   - list Nemotron 3 in `supported-models.mdx`;
   - rewrite the speaker sections of `transcription.mdx` and
     `media-pass.mdx`, stating the eight-speaker limit;
   - publish the qualification numbers.

Separately, at any point: [dilated convolution on
Metal](#dilated-convolution-on-metal). It is independent of every step above.

**Gate on step 1:** Nemotron 3 ships only if it beats the CAM++ baseline on
every dataset and keeps missed speech on AMI below Sortformer v2.1's published
20.5%. Otherwise, run Sortformer v2.1 and community-1 on the same harness
before choosing.

## Qualification results

Run on 2026-12-12 and 13 with the harness in
`zig/pkg/inference/scripts/diarization`, scored with and without a 0.25 s
collar, on:

- the VoxConverse test set (232 files);
- the AMI single-distant-microphone test set (16 meetings);
- the AISHELL-4 test set (20 Mandarin meetings), first array channel.

- **CAM++** is the last main build before its removal, served by
  `antfly-inference run` on CPU and called through `/ai/v1/chunk`.
- **Nemotron 3** is the shipped build on CUDA (NVIDIA GB10), `--profile
  offline`, one CLI process per file.

| Corpus | System | DER (0.25 s collar) | DER (no collar) | JER | Missed | False alarm | Confusion |
|---|---|---|---|---|---|---|---|
| VoxConverse test | CAM++ | 17.6% | 20.9% | 26.9% | 4.1% | 8.3% | 5.2% |
| VoxConverse test | Nemotron 3 | **7.2%** | **9.7%** | **18.4%** | 1.4% | 2.4% | 3.4% |
| AMI SDM test | CAM++ | 83.8% | 85.0% | 80.7% | 80.3% | 1.4% | 2.1% |
| AMI SDM test | Nemotron 3 | **13.1%** | **16.9%** | **16.2%** | 10.6% | 1.6% | 0.9% |
| AISHELL-4 test | CAM++ | 50.1% | 52.4% | 55.0% | 45.5% | 1.1% | 3.6% |
| AISHELL-4 test | Nemotron 3 | **7.6%** | **11.4%** | **11.5%** | 1.5% | 3.2% | 2.9% |

Missed speech, false alarm and confusion are shares of scored speech at the
0.25 s collar.

VoxConverse DER at the 0.25 s collar by number of reference speakers:

| Speakers (files) | CAM++ | Nemotron 3 |
|---|---|---|
| 1–4 (86) | 15.9% | 4.2% |
| 5–8 (85) | 18.5% | 3.6% |
| 9+ (61) | 17.7% | 13.5% |

All AMI meetings have four speakers; all AISHELL-4 meetings have five to
eight.

- **AISHELL-4.** CAM++ misses 46% of the speech, again mostly quiet
  far-field audio below its gate.
- **AMI.** CAM++ misses 80% of the speech. Its RMS speech gate rejects most
  of the quiet far-field audio, so its 505× real-time speed on that corpus
  mostly measures skipped audio.
- **Nine or more speakers.** Nemotron 3's error triples above eight speakers,
  as [More than eight speakers](#more-than-eight-speakers) expects. 15 of the
  171 VoxConverse files that could fill all eight slots were reported
  `speakers_saturated`.
- **Speed.** Nemotron 3 ran at 11.3× real time on average (median 12.8×).
  That figure includes process start and model load for every file.

**Gate:** passed. Nemotron 3 beats CAM++ on all three corpora, and its AMI missed
speech (10.6%) is below Sortformer v2.1's published 20.5%. CALLHOME was not
run: it is LDC-licensed, and the harness only indexes a local copy.

## Resolved questions

- **Threshold and smoothing defaults:** per latency profile, tuned on the
  harness, shipped as model metadata, not public API
  ([Post-processing defaults](#post-processing-defaults)).
- **Labels during live transcription:** only on final segments, emitted after
  the diarizer's right context, never revised; a speaker change closes a
  segment ([Dictation](#dictation)).
- **Recordings that fill all eight slots:** reported as
  `speakers_saturated: true`, not an error
  ([More than eight speakers](#more-than-eight-speakers)).

## References

Code and specs, on origin/main `71fe7540a6`:

- `zig/pkg/inference/src/pipelines/speaker_embedding.zig`: fbank front end,
  CAM++ embedder, transcript clustering and labelling
- `zig/lib/chunker/src/diarization.zig`: online speaker registry and timeline
  for the media pass
- `zig/lib/chunker/src/outputs.zig`: per-target diarization config and
  `speaker_spans`
- `zig/pkg/inference/src/pipelines/media_speaker_state.zig`,
  `media_speaker_timeline.zig`, `media_speaker_flights.zig`,
  `speaker_model_cache.zig`, `speaker_revision_cache.zig`,
  `media_index_cache.zig`
- `zig/pkg/inference/src/pipelines/media_chunking.zig`: speaker analysis for
  audio and video windows, `audio_speaker_turns` policy checks
- `zig/pkg/inference/src/server/server.zig`: `resolveChunkSpeakerPath`,
  the media-pass speaker driver loop, how `audio_boundary` is set
- `zig/pkg/inference/src/pipelines/silero_vad.zig`, `vad.zig`
- `zig/pkg/inference/src/graph/metal_capabilities.zig`: dilated convolutions
  declined on Metal
- `zig/pkg/inference/src/architectures/parakeet.zig`,
  `pipelines/parakeet_features.zig`, `docs/design/audio/parakeet-runtime.md`
- `zig/lib/transcribing/src/mod.zig`: provider diarization support and
  Vertex `DiarizationConfig`
- `specs/openapi/shared/chunking.yaml`: `ChunkDiarizationConfig`,
  `ChunkSpeakerSpan`, `speaker_spans`, `speaker_scope`,
  `policy.audio_speaker_turns`
- `specs/openapi/inference/api.yaml`: `/chunk` description,
  `AudioReadCapabilities`, `AudioReadSegment.speaker`, `DictateRequest`,
  `DictationSegment.speaker`, `DictationEvent`, `TranscriptionSessionRequest`,
  `TranscriptionEvent`
- `specs/openapi/antfly/audio.yaml`: `STTRequest.diarization`,
  `STTResponse.speakers`, `TranscriptSegment.speaker`
- `specs/openapi/antfly/indexes.yaml`: `TranscriberEnrichmentConfig.diarization`
- `specs/openapi/antfly/metadata.yaml`: chunk `_speaker`, transcript unit `speaker`
- `docs/guides/transcription.mdx` (Local Speaker Labels),
  `docs/guides/media-pass.mdx` (Speaker Diarization and Turn Boundaries),
  `docs/design/media-pass.md`, `docs/design/declarative-document-models.md`,
  `docs/design/apple-intelligence-provider.md`, `docs/design/table-privacy.md`
- `docs/plans/model-aware-media-chunking.md`: video does not implicitly
  consume its audio track
- `zig/e2e/inference/models.py`, `test_transcribe.py`
  (`test_whisper_tiny_diarizes_two_speakers`), `test_model_helpers.py`

External:

- [Nemotron 3 Diarization model card](https://huggingface.co/nvidia/Nemotron-3-Diarization)
- [NVIDIA: Know Who Spoke When with Nemotron 3 Diarization](https://huggingface.co/blog/nvidia/nemotron-diarization)
- [Nemotron 3 Diarization in Transformers](https://huggingface.co/docs/transformers/main/model_doc/nemotron3_diarization)
- [MarkTechPost: NVIDIA releases Nemotron 3 Diarization](https://www.marktechpost.com/2026/09/23/nvidia-releases-nemotron-3-diarization/)
- [Streaming Sortformer 4spk v2.1 model card](https://huggingface.co/nvidia/diar_streaming_sortformer_4spk-v2.1)
- [Benchmarking Diarization Models (arXiv 2509.26177)](https://www.alphaxiv.org/abs/2509.26177)
- [Soniqo diarization benchmarks](https://soniqo.audio/benchmarks/diarization)
- [Kili Technology: speaker diarization models, benchmarks and failure modes](https://kili-technology.com/blog/speaker-diarization-models-guide-benchmarks-and-failure-modes-2026)
- [raven.eval: streaming Sortformer v2 on CALLHOME-de and AMI](https://github.com/PhilflowIO/raven.eval/pull/13)
- [DiariZen tutorial (arXiv 2604.21507)](https://arxiv.org/pdf/2604.21507)
