import {
  Button,
  FileUpload,
  Input,
  Label,
  RadioGroup,
  RadioGroupItem,
  Switch,
} from "@antfly/design-system";
import {
  FormField,
  StatusLabel,
  WorkbenchPage,
  WorkbenchRequest,
  WorkbenchResult,
} from "@antfly/design-system/console";
import { useCallback, useEffect, useId, useMemo, useRef, useState } from "react";
import { useSelectedInferenceModels } from "@/hooks/use-connections";
import { useToolConnection, useToolForm, useToolModels } from "@/hooks/use-model-playground";
import { useAudioRecorder, useTranscription } from "@/hooks/use-transcribe";
import { formatDuration, formatFileSize } from "@/lib/audio-utils";
import { readView } from "@/lib/explorers";
import {
  formatToolTime,
  startingModel,
  toolErrorMessage,
  toolFailureData,
} from "@/lib/model-playground";
import {
  type AudioSource,
  audioReaderChoices,
  defaultTranscribeForm,
  rawAnswers,
  rawRequests,
  readTranscribeForm,
  SPLIT_AFTER_SECONDS,
  segmentRange,
  segmentStatus,
  segmentText,
  splitsAudio,
  TRANSCRIBE_BEFORE,
  TRANSCRIBE_DESCRIPTION,
  TRANSCRIBE_EMPTY,
  TRANSCRIBE_FAILURE,
  TRANSCRIBE_PATH,
  TRANSCRIBE_VIEWS,
  type TranscribeAudio,
  type TranscribeForm,
  type TranscribeRun,
  type TranscribeSegment,
  TranscriptProblem,
  transcribeParams,
  transcribeSettings,
  transcribeSummary,
  transcriptText,
  VOICE_RANGES,
  voiceDetectors,
} from "@/lib/playground/transcribe";
import { ConnectionField, ModelField, noModelNotice } from "./playground-parts";

const RUN = "Transcribe audio";

/** Transcribe: recorded or chosen audio turned into text, segment by segment. */
export function TranscribePlaygroundPage() {
  const connection = useToolConnection();
  const transcribers = useSelectedInferenceModels("transcriber");
  const readers = useSelectedInferenceModels("reader");
  const generators = useSelectedInferenceModels("generator");
  const chunkers = useSelectedInferenceModels("chunker");
  const cleaners = useToolModels("generator", "text");
  const audioReaders = useMemo(
    () => audioReaderChoices(transcribers.models, readers.models, generators.models),
    [transcribers.models, readers.models, generators.models]
  );
  const models = useMemo(() => audioReaders.map((model) => model.name), [audioReaders]);
  const detectors = useMemo(() => voiceDetectors(chunkers.models), [chunkers.models]);
  const loading = transcribers.loading || readers.loading || generators.loading;

  const address = useToolForm<TranscribeForm>({
    tool: "transcribe",
    path: TRANSCRIBE_PATH,
    // The settings an address holds load into the form. The audio is never in it.
    read: (params) => readTranscribeForm(params),
    write: transcribeParams,
    initial: defaultTranscribeForm,
    draft: false,
  });
  const { form, setForm } = address;
  const set = (patch: Partial<TranscribeForm>) => setForm((held) => ({ ...held, ...patch }));

  // A form that names no model takes the first one listed, for each model it runs.
  const offered = startingModel("", models);
  const offeredDetector = startingModel("", detectors);
  const offeredCleaner = startingModel("", cleaners.models);
  useEffect(() => {
    setForm((held) => ({
      ...held,
      model: held.model || offered,
      voiceModel: held.voiceModel || offeredDetector,
      cleanupModel: held.cleanupModel || offeredCleaner,
    }));
  }, [offered, offeredDetector, offeredCleaner, setForm]);

  const transcription = useTranscription();
  const [audio, setAudio] = useState<TranscribeAudio | null>(null);
  const [file, setFile] = useState<File | null>(null);
  const [fileProblem, setFileProblem] = useState<string | null>(null);
  const recordingUrl = useRef<string | null>(null);
  const takeAudio = useCallback((next: TranscribeAudio | null) => {
    if (recordingUrl.current) URL.revokeObjectURL(recordingUrl.current);
    recordingUrl.current = next?.url.startsWith("blob:") ? next.url : null;
    setAudio(next);
  }, []);
  useEffect(
    () => () => {
      if (recordingUrl.current) URL.revokeObjectURL(recordingUrl.current);
    },
    []
  );
  const recorder = useAudioRecorder(takeAudio);

  const chooseFile = (files: FileList | null) => {
    const chosen = files?.[0] ?? null;
    setFileProblem(null);
    if (!chosen) {
      setFile(null);
      takeAudio(null);
      return;
    }
    if (!chosen.type.startsWith("audio/")) {
      setFileProblem("This file is not audio. Choose a WAV, MP3, FLAC or OGG file.");
      return;
    }
    const reader = new FileReader();
    reader.onload = () => {
      const url = String(reader.result ?? "");
      setFile(chosen);
      takeAudio({
        name: chosen.name,
        base64: url.split(",")[1] ?? "",
        url,
        mimeType: chosen.type,
        size: chosen.size,
        duration: null,
      });
    };
    reader.readAsDataURL(chosen);
  };

  const chooseSource = (source: AudioSource) => {
    if (source === form.source) return;
    recorder.discard();
    setFile(null);
    setFileProblem(null);
    takeAudio(null);
    set({ source });
  };

  const reader = audioReaders.find((model) => model.name === form.model);
  const languageControl = reader?.forcedLanguage ?? true;
  const { settings, needs } = transcribeSettings(form, languageControl);
  const audioNeeds = recorder.recording
    ? "Stop recording first."
    : audio
      ? null
      : form.source === "mic"
        ? "Record audio first."
        : "Choose an audio file.";
  const runNeeds = needs ?? audioNeeds;
  const status =
    settings && audio && settings.voice
      ? splitsAudio(settings, audio)
        ? "This finds the stretches of speech first, then transcribes each."
        : `Audio of ${SPLIT_AFTER_SECONDS} seconds or less is transcribed whole.`
      : undefined;

  const runTranscribe = () => {
    if (!settings || !audio || runNeeds) return;
    address.submit(() => undefined);
    transcription.start(settings, audio);
  };

  const view = readView(address.params, TRANSCRIBE_VIEWS);
  const { current, previous, running, error } = transcription;
  // A failed run shows the segments it finished. With none, the template keeps the last result.
  const finished = !!current?.segments.some((segment) => segment.status === "done");
  const shown: TranscribeRun | null =
    current && (!error || finished) ? current : !running && !error ? previous : null;
  const nothing = !!current && !running && !error && current.split && current.segments.length === 0;
  const transcript = shown ? transcriptText(shown) : "";
  const failed = !!error && !running;

  const reset = () => {
    transcription.clear();
    recorder.discard();
    setFile(null);
    setFileProblem(null);
    takeAudio(null);
    address.reset();
    setForm({
      ...defaultTranscribeForm(),
      model: offered,
      voiceModel: offeredDetector,
      cleanupModel: offeredCleaner,
    });
  };

  return (
    <WorkbenchPage
      title="Transcribe"
      description={TRANSCRIBE_DESCRIPTION}
      reset={{ label: "Reset request", onSelect: reset }}
      run={{ label: RUN, running, needs: runNeeds, status }}
      onRun={runTranscribe}
      onCancel={transcription.cancel}
      missing={
        !loading && models.length === 0
          ? noModelNotice({ kind: "transcription", type: "transcriber" })
          : null
      }
    >
      <WorkbenchRequest>
        <ConnectionField connection={connection} onChoose={transcription.clear} />
        <ModelField
          label="Transcription model"
          help="A transcriber, or a reader or generator that takes audio."
          value={form.model}
          models={models}
          loading={loading}
          onChange={(model) => {
            transcription.cancel();
            set({ model });
          }}
        />
        <LanguageField
          value={form.language}
          control={languageControl}
          onChange={(language) => set({ language })}
        />
        <AudioField
          source={form.source}
          onSource={chooseSource}
          audio={audio}
          file={file}
          fileProblem={fileProblem}
          onFiles={chooseFile}
          onDuration={(duration) =>
            setAudio((held) => (held && held.duration === null ? { ...held, duration } : held))
          }
          onRemove={() => {
            setFile(null);
            takeAudio(null);
          }}
          recorder={recorder}
        />
        <VoiceFields form={form} detectors={detectors} loading={chunkers.loading} onChange={set} />
        <CleanupFields
          form={form}
          models={cleaners.models}
          loading={cleaners.loading}
          onChange={set}
        />
      </WorkbenchRequest>
      <WorkbenchResult
        title="Transcript"
        before={TRANSCRIBE_BEFORE}
        partial
        summary={shown && !nothing && shown.took !== null ? transcribeSummary(shown) : undefined}
        ran={shown && !nothing ? ranFacts(shown) : undefined}
        empty={nothing ? TRANSCRIBE_EMPTY : null}
        error={
          failed
            ? {
                title: "Unable to transcribe this audio",
                message:
                  error instanceof TranscriptProblem
                    ? error.message
                    : toolErrorMessage(TRANSCRIBE_FAILURE, error),
                data: toolFailureData(error) ?? undefined,
              }
            : null
        }
        views={{
          value: view,
          options: [...TRANSCRIBE_VIEWS],
          hrefFor: (chosen) => address.viewHref(chosen, "text"),
        }}
        raw={{
          request: settings ? rawRequests(settings, audio) : null,
          response: shown ? rawAnswers(shown) : null,
        }}
        copy={transcript ? { label: "Copy transcript", value: transcript } : undefined}
      >
        {shown && !nothing && shown.segments.length > 0 ? <Segments run={shown} /> : undefined}
      </WorkbenchResult>
    </WorkbenchPage>
  );
}

function ranFacts(run: TranscribeRun) {
  const more = [
    ...(run.split && run.settings.voice
      ? [{ label: "Voice detection", value: run.settings.voice.model }]
      : []),
    ...(run.settings.cleanupModel ? [{ label: "Cleanup", value: run.settings.cleanupModel }] : []),
  ];
  return {
    count: { label: "Segments", value: `${run.segments.length}` },
    model: run.model,
    time: run.took !== null ? formatToolTime(run.took) : undefined,
    more: more.length > 0 ? more : undefined,
  };
}

function LanguageField({
  value,
  control,
  onChange,
}: {
  value: string;
  control: boolean;
  onChange: (language: string) => void;
}) {
  const helpId = useId();
  return (
    <FormField label="Language">
      {(field) => (
        <>
          <Input
            {...field}
            aria-describedby={helpId}
            autoComplete="off"
            spellCheck={false}
            disabled={!control}
            placeholder={control ? "Detected" : undefined}
            value={control ? value : ""}
            onChange={(event) => onChange(event.target.value)}
          />
          <p id={helpId} className="text-xs text-muted-foreground">
            {control
              ? "A language code such as en or es. Left empty, the model detects the language."
              : "This model detects the language itself and takes none."}
          </p>
        </>
      )}
    </FormField>
  );
}

function AudioField({
  source,
  onSource,
  audio,
  file,
  fileProblem,
  onFiles,
  onDuration,
  onRemove,
  recorder,
}: {
  source: AudioSource;
  onSource: (source: AudioSource) => void;
  audio: TranscribeAudio | null;
  file: File | null;
  fileProblem: string | null;
  onFiles: (files: FileList | null) => void;
  onDuration: (seconds: number) => void;
  onRemove: () => void;
  recorder: ReturnType<typeof useAudioRecorder>;
}) {
  const micId = useId();
  const fileId = useId();
  return (
    <div className="flex w-full flex-col gap-3" data-slot="transcribe-audio">
      <span className="text-sm font-medium">Audio</span>
      <RadioGroup
        value={source}
        onValueChange={(value) => onSource(value as AudioSource)}
        aria-label="Audio from"
        className="flex flex-wrap gap-x-6 gap-y-2"
      >
        <div className="flex items-center gap-2">
          <RadioGroupItem id={micId} value="mic" />
          <Label htmlFor={micId}>Microphone</Label>
        </div>
        <div className="flex items-center gap-2">
          <RadioGroupItem id={fileId} value="file" />
          <Label htmlFor={fileId}>File</Label>
        </div>
      </RadioGroup>
      {source === "file" ? (
        <FileUpload
          aria-label="Audio file"
          label="Audio file"
          description="Drag an audio file here, or choose one: WAV, MP3, FLAC, OGG and more."
          actionLabel="Choose file"
          clearLabel="Remove file"
          accept="audio/*"
          file={file}
          error={fileProblem}
          onFilesChange={onFiles}
        />
      ) : (
        <div className="flex flex-col gap-2">
          <div className="flex flex-wrap items-center gap-3">
            {recorder.recording ? (
              <>
                <Button type="button" variant="outline" onClick={() => void recorder.stop()}>
                  Stop recording
                </Button>
                <StatusLabel kind="error" label="Recording" />
                <span className="font-mono text-sm tabular-nums">
                  {formatDuration(recorder.seconds)}
                </span>
              </>
            ) : (
              <Button
                type="button"
                variant="outline"
                disabled={recorder.starting}
                onClick={() => void recorder.start()}
              >
                {recorder.starting ? "Opening microphone" : audio ? "Record again" : "Record audio"}
              </Button>
            )}
          </div>
          {recorder.problem ? <p className="text-sm text-destructive">{recorder.problem}</p> : null}
        </div>
      )}
      {audio && !recorder.recording ? (
        <div className="flex flex-col gap-2">
          <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
            {source === "mic" ? (
              <span className="min-w-0 truncate text-sm font-medium">{audio.name}</span>
            ) : null}
            <span className="text-xs text-muted-foreground">
              {[
                source === "mic" ? formatFileSize(audio.size) : null,
                audio.duration !== null ? `Length ${formatDuration(audio.duration)}` : null,
              ]
                .filter(Boolean)
                .join(", ")}
            </span>
            {source === "mic" ? (
              <Button
                type="button"
                variant="ghost"
                size="sm"
                className="ml-auto"
                onClick={onRemove}
              >
                Remove recording
              </Button>
            ) : null}
          </div>
          {/* biome-ignore lint/a11y/useMediaCaption: speech the person recorded or chose has no captions until it is transcribed */}
          <audio
            controls
            src={audio.url}
            className="w-full"
            aria-label={`Play ${audio.name}`}
            onLoadedMetadata={(event) => {
              const seconds = event.currentTarget.duration;
              if (Number.isFinite(seconds)) onDuration(seconds);
            }}
          />
        </div>
      ) : null}
      <p className="text-xs text-muted-foreground">
        The audio stays on this page. The address keeps the settings, without the audio.
      </p>
    </div>
  );
}

function VoiceFields({
  form,
  detectors,
  loading,
  onChange,
}: {
  form: TranscribeForm;
  detectors: string[];
  loading: boolean;
  onChange: (patch: Partial<TranscribeForm>) => void;
}) {
  const switchId = useId();
  const helpId = useId();
  return (
    <div className="flex w-full flex-col gap-3">
      <div className="flex items-start gap-3">
        <Switch
          id={switchId}
          checked={form.voice}
          aria-describedby={helpId}
          onCheckedChange={(voice) => onChange({ voice })}
        />
        <div className="flex flex-col gap-0.5">
          <Label htmlFor={switchId}>Voice detection</Label>
          <p id={helpId} className="text-xs text-muted-foreground">
            {`Splits audio longer than ${SPLIT_AFTER_SECONDS} seconds into the stretches where someone speaks, and transcribes each.`}
          </p>
        </div>
      </div>
      {form.voice ? (
        <div className="flex flex-col gap-3 border-l pl-4">
          <ModelField
            label="Voice detection model"
            help="A chunker that takes audio."
            value={form.voiceModel}
            models={detectors}
            loading={loading}
            onChange={(voiceModel) => onChange({ voiceModel })}
          />
          <div className="grid grid-cols-1 gap-3 sm:grid-cols-2">
            <NumberField
              label="Speech threshold"
              help="From 0 to 1. Higher needs clearer speech."
              range={VOICE_RANGES.threshold}
              value={form.threshold}
              onChange={(threshold) => onChange({ threshold })}
            />
            <NumberField
              label="Shortest silence (ms)"
              help="A pause this long ends a segment."
              range={VOICE_RANGES.silence}
              value={form.silence}
              onChange={(silence) => onChange({ silence })}
            />
            <NumberField
              label="Shortest speech (ms)"
              help="Shorter speech is left out."
              range={VOICE_RANGES.speech}
              value={form.speech}
              onChange={(speech) => onChange({ speech })}
            />
            <NumberField
              label="Speech padding (ms)"
              help="Added before and after each segment."
              range={VOICE_RANGES.pad}
              value={form.pad}
              onChange={(pad) => onChange({ pad })}
            />
          </div>
        </div>
      ) : null}
    </div>
  );
}

function NumberField({
  label,
  help,
  range,
  value,
  onChange,
}: {
  label: string;
  help: string;
  range: { min: number; max: number; step: number };
  value: string;
  onChange: (value: string) => void;
}) {
  const helpId = useId();
  return (
    <FormField label={label}>
      {(field) => (
        <>
          <Input
            {...field}
            aria-describedby={helpId}
            type="number"
            min={range.min}
            max={range.max}
            step={range.step}
            value={value}
            onChange={(event) => onChange(event.target.value)}
          />
          <p id={helpId} className="text-xs text-muted-foreground">
            {help}
          </p>
        </>
      )}
    </FormField>
  );
}

function CleanupFields({
  form,
  models,
  loading,
  onChange,
}: {
  form: TranscribeForm;
  models: string[];
  loading: boolean;
  onChange: (patch: Partial<TranscribeForm>) => void;
}) {
  const switchId = useId();
  const helpId = useId();
  return (
    <div className="flex w-full flex-col gap-3">
      <div className="flex items-start gap-3">
        <Switch
          id={switchId}
          checked={form.cleanup}
          aria-describedby={helpId}
          onCheckedChange={(cleanup) => onChange({ cleanup })}
        />
        <div className="flex flex-col gap-0.5">
          <Label htmlFor={switchId}>Cleanup</Label>
          <p id={helpId} className="text-xs text-muted-foreground">
            A generator rewrites each segment: it removes filler words, fixes grammar and
            punctuation, and keeps the last version of a self-correction.
          </p>
        </div>
      </div>
      {form.cleanup ? (
        <div className="flex flex-col gap-3 border-l pl-4">
          <ModelField
            label="Cleanup model"
            help={models.length > 0 ? "A generator that takes text." : undefined}
            value={form.cleanupModel}
            models={models}
            loading={loading}
            onChange={(cleanupModel) => onChange({ cleanupModel })}
          />
        </div>
      ) : null}
    </div>
  );
}

function Segments({ run }: { run: TranscribeRun }) {
  const cleanup = !!run.settings.cleanupModel;
  return (
    <ol aria-label="Segments" className="flex flex-col divide-y divide-border border-y">
      {run.segments.map((segment, at) => (
        <SegmentRow
          // Segments keep their place in the audio for the length of a run.
          // biome-ignore lint/suspicious/noArrayIndexKey: a segment is its place in the audio
          key={at}
          number={at + 1}
          segment={segment}
          cleanup={cleanup}
        />
      ))}
    </ol>
  );
}

function SegmentRow({
  number,
  segment,
  cleanup,
}: {
  number: number;
  segment: TranscribeSegment;
  cleanup: boolean;
}) {
  const range = segmentRange(segment);
  const text = segmentText(segment);
  const done = segment.status === "done";
  return (
    <li className="flex flex-col gap-2 py-3">
      <div className="flex flex-wrap items-center gap-x-3 gap-y-1">
        <span className="text-sm font-medium">{`Segment ${number}`}</span>
        {range ? (
          <span className="font-mono text-xs text-muted-foreground tabular-nums">{range}</span>
        ) : null}
        <StatusLabel {...segmentStatus(segment)} />
        {done && text ? <CopySegment number={number} text={text} /> : null}
      </div>
      {cleanup ? (
        <div className="grid grid-cols-1 gap-3 md:grid-cols-2">
          <div className="flex min-w-0 flex-col gap-1">
            <span className="text-xs font-medium text-muted-foreground">As heard</span>
            <SegmentWords segment={segment} text={segment.heard} />
          </div>
          <div className="flex min-w-0 flex-col gap-1">
            <span className="text-xs font-medium text-muted-foreground">After cleanup</span>
            <SegmentWords
              segment={segment}
              text={segment.heard === null ? null : segment.cleaned}
              cleaned
            />
          </div>
        </div>
      ) : (
        <SegmentWords segment={segment} text={segment.heard} />
      )}
      {segment.problem ? <p className="text-sm text-destructive">{segment.problem}</p> : null}
    </li>
  );
}

function SegmentWords({
  segment,
  text,
  cleaned = false,
}: {
  segment: TranscribeSegment;
  text: string | null;
  cleaned?: boolean;
}) {
  if (text) return <p className="whitespace-pre-wrap break-words text-sm">{text}</p>;
  let note = "";
  if (segment.status === "done") note = cleaned ? "Not cleaned up." : "No speech in this segment.";
  else if (segment.status === "stopped") note = "Not transcribed.";
  else if (cleaned && segment.status === "cleaning") note = "Cleaning up.";
  else if (!cleaned || segment.heard === null) note = "Not transcribed yet.";
  return <p className="text-sm text-muted-foreground">{note}</p>;
}

function CopySegment({ number, text }: { number: number; text: string }) {
  const [copied, setCopied] = useState(false);
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(
    () => () => {
      if (timer.current) clearTimeout(timer.current);
    },
    []
  );
  return (
    <Button
      type="button"
      variant="ghost"
      size="sm"
      className="ml-auto"
      aria-label={copied ? `Copied segment ${number}` : `Copy segment ${number}`}
      onClick={async () => {
        try {
          await navigator.clipboard.writeText(text);
        } catch {
          return;
        }
        setCopied(true);
        if (timer.current) clearTimeout(timer.current);
        timer.current = setTimeout(() => setCopied(false), 2000);
      }}
    >
      {copied ? "Copied" : "Copy segment"}
    </Button>
  );
}
