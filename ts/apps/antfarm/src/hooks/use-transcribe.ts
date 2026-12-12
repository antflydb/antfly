/**
 * Transcribe on its page: the run, whose segments arrive one by one, and the
 * microphone recording the audio is taken from.
 */

import { useCallback, useEffect, useRef, useState } from "react";
import { useInferenceConnection } from "@/hooks/use-api-connection";
import { arrayBufferToBase64, downsampleBuffer, encodeWAV } from "@/lib/audio-utils";
import {
  runTranscription,
  stopRun,
  type TranscribeAudio,
  type TranscribeRun,
  type TranscribeSettings,
} from "@/lib/playground/transcribe";

interface RunState {
  /** The run in progress, or the last one, with the segments that have arrived. */
  current: TranscribeRun | null;
  /** The last run that ended well, shown while the next has nothing yet. */
  previous: TranscribeRun | null;
  running: boolean;
  error: unknown;
}

const IDLE: RunState = { current: null, previous: null, running: false, error: null };

/**
 * A transcription run at the inference address in use. Choosing another
 * connection stops the run and lets its result go.
 */
export function useTranscription() {
  const inference = useInferenceConnection();
  const [state, setState] = useState<RunState>(IDLE);
  const controller = useRef<AbortController | null>(null);

  const cancel = useCallback(() => {
    if (!controller.current) return;
    controller.current.abort();
    controller.current = null;
    setState((held) => ({
      ...held,
      running: false,
      current: held.current ? stopRun(held.current) : null,
    }));
  }, []);

  const clear = useCallback(() => {
    controller.current?.abort();
    controller.current = null;
    setState(IDLE);
  }, []);

  // biome-ignore lint/correctness/useExhaustiveDependencies: another inference address lets the result go
  useEffect(() => clear(), [inference.apiUrl, clear]);
  useEffect(() => () => controller.current?.abort(), []);

  const start = useCallback(
    (settings: TranscribeSettings, audio: TranscribeAudio) => {
      controller.current?.abort();
      const own = new AbortController();
      controller.current = own;
      setState((held) => ({
        current: null,
        previous: held.current && !held.error ? held.current : held.previous,
        running: true,
        error: null,
      }));
      const mine = () => controller.current === own && !own.signal.aborted;
      runTranscription(inference, settings, audio, own.signal, (run) => {
        if (mine()) setState((held) => ({ ...held, current: run }));
      })
        .then((run) => {
          if (!mine()) return;
          controller.current = null;
          setState((held) => ({ ...held, current: run, previous: run, running: false }));
        })
        .catch((error: unknown) => {
          if (!mine()) return;
          controller.current = null;
          setState((held) => ({
            ...held,
            running: false,
            error,
            current: held.current ? stopRun(held.current) : null,
          }));
        });
    },
    [inference]
  );

  return { ...state, start, cancel, clear };
}

/** The sample rate the recording is sent at. */
const RECORDED_RATE = 16_000;

/**
 * Records from the microphone into a 16 kHz WAV, with the seconds recorded
 * so far. `problem` says why nothing was recorded.
 */
export function useAudioRecorder(onRecorded: (audio: TranscribeAudio) => void) {
  const [recording, setRecording] = useState(false);
  const [starting, setStarting] = useState(false);
  const [seconds, setSeconds] = useState(0);
  const [problem, setProblem] = useState<string | null>(null);
  const stream = useRef<MediaStream | null>(null);
  const context = useRef<AudioContext | null>(null);
  const processor = useRef<ScriptProcessorNode | null>(null);
  const source = useRef<MediaStreamAudioSourceNode | null>(null);
  const buffers = useRef<Float32Array[]>([]);
  const timer = useRef<ReturnType<typeof setInterval> | null>(null);
  const recorded = useRef(onRecorded);
  recorded.current = onRecorded;

  const release = useCallback(() => {
    if (timer.current) clearInterval(timer.current);
    timer.current = null;
    processor.current?.disconnect();
    processor.current = null;
    source.current?.disconnect();
    source.current = null;
    for (const track of stream.current?.getTracks() ?? []) track.stop();
    stream.current = null;
    void context.current?.close();
    context.current = null;
  }, []);

  useEffect(() => release, [release]);

  const start = useCallback(async () => {
    setProblem(null);
    setStarting(true);
    try {
      const media = await navigator.mediaDevices.getUserMedia({
        audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true },
      });
      stream.current = media;
      const audioContext = new AudioContext();
      context.current = audioContext;
      const input = audioContext.createMediaStreamSource(media);
      source.current = input;
      // ScriptProcessorNode runs in every browser the console supports.
      const node = audioContext.createScriptProcessor(4096, 1, 1);
      processor.current = node;
      buffers.current = [];
      node.onaudioprocess = (event) => {
        buffers.current.push(new Float32Array(event.inputBuffer.getChannelData(0)));
      };
      input.connect(node);
      node.connect(audioContext.destination);
      setRecording(true);
      setSeconds(0);
      const began = Date.now();
      timer.current = setInterval(() => setSeconds((Date.now() - began) / 1000), 100);
    } catch {
      release();
      setProblem("The browser did not allow the microphone. Allow it for this site and try again.");
    } finally {
      setStarting(false);
    }
  }, [release]);

  const stop = useCallback(async () => {
    const rate = context.current?.sampleRate ?? 48_000;
    release();
    setRecording(false);
    const held = buffers.current;
    buffers.current = [];
    const length = held.reduce((sum, buffer) => sum + buffer.length, 0);
    if (length === 0) {
      setProblem("No audio was recorded. Check the microphone and record again.");
      return;
    }
    const samples = new Float32Array(length);
    let offset = 0;
    for (const buffer of held) {
      samples.set(buffer, offset);
      offset += buffer.length;
    }
    const resampled = await downsampleBuffer(samples, rate, RECORDED_RATE);
    const wav = encodeWAV(resampled, RECORDED_RATE);
    recorded.current({
      name: "recording.wav",
      base64: arrayBufferToBase64(wav),
      url: URL.createObjectURL(new Blob([wav], { type: "audio/wav" })),
      mimeType: "audio/wav",
      size: wav.byteLength,
      duration: resampled.length / RECORDED_RATE,
    });
  }, [release]);

  /** Stops a recording and keeps nothing of it. */
  const discard = useCallback(() => {
    release();
    buffers.current = [];
    setRecording(false);
    setProblem(null);
  }, [release]);

  return { recording, starting, seconds, problem, start, stop, discard };
}
