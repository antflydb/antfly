// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

export function actionLabelForTask(task) {
  if (task === 'embed' || task === 'clip-embed') return 'Embed Text';
  if (task === 'extract') return 'Extract Entities';
  if (task === 'relations') return 'Extract Relations';
  if (task === 'transcribe') return 'Transcribe Audio';
  if (task === 'seq2seq') return 'Generate Text';
  if (task === 'generate') return 'Generate Response';
  return 'Run Model';
}

export function isGemma4ImageProjectorKind(projectorKind) {
  return projectorKind === 'clip_gemma4_image' || projectorKind === 'clip_gemma4_image_audio';
}

export function isGemma4AudioProjectorKind(projectorKind) {
  return projectorKind === 'clip_gemma4_audio' || projectorKind === 'clip_gemma4_image_audio';
}

export function supportsBrowserMultimodal(task, config, projectorKind) {
  if (task !== 'generate' || !config) return false;
  return typeof projectorKind === 'string' && projectorKind.length > 0;
}

export function computeMediaUiState({ task, config, projectorKind }) {
  if (task === 'extract' || task === 'relations') {
    return {
      imageEnabled: false,
      audioEnabled: false,
      imageHint: 'This task does not use image input.',
      audioHint: 'This task does not use audio input.',
    };
  }

  if (task === 'transcribe') {
    return {
      imageEnabled: false,
      audioEnabled: true,
      imageHint: 'This task does not use image input.',
      audioHint: 'Required. Select an audio clip and the page will transcribe it with Whisper.',
    };
  }

  const multimodal = supportsBrowserMultimodal(task, config, projectorKind);
  const hasExternalProjector = typeof projectorKind === 'string' && projectorKind.length > 0;
  const externalImage = hasExternalProjector && isGemma4ImageProjectorKind(projectorKind);
  const externalAudio = hasExternalProjector && isGemma4AudioProjectorKind(projectorKind);

  if (hasExternalProjector) {
    if (isGemma4ImageProjectorKind(projectorKind)) {
      return {
        imageEnabled: multimodal && externalImage,
        audioEnabled: externalAudio,
        imageHint: 'Optional. External Gemma 4 projector loaded. Selected image bytes will be encoded through the projector before multimodal prefill.',
        audioHint: externalAudio
          ? 'Optional. External Gemma 4 audio projector loaded. Selected audio clips will be encoded before multimodal prefill.'
          : 'This external projector does not expose audio support in the browser path.',
      };
    }
    if (isGemma4AudioProjectorKind(projectorKind)) {
      return {
        imageEnabled: false,
        audioEnabled: externalAudio,
        imageHint: 'This external projector does not expose image support in the browser path.',
        audioHint: 'Optional. External Gemma 4 audio projector loaded. Selected audio clips will be encoded before multimodal prefill.',
      };
    }
    return {
      imageEnabled: multimodal && externalImage,
      audioEnabled: externalAudio,
      imageHint: `Optional. External projector ${projectorKind} is loaded.`,
      audioHint: `Optional. External projector ${projectorKind} is loaded.`,
    };
  }

  return {
    imageEnabled: false,
    audioEnabled: false,
    imageHint: 'Optional. Enabled when an external Gemma 4 image projector is loaded.',
    audioHint: 'Optional. Enabled when an external Gemma 4 audio projector is loaded.',
  };
}

export function expandedGemma4ImageSequenceText(tokenCount) {
  if (!Number.isInteger(tokenCount) || tokenCount <= 0) {
    throw new Error('Gemma4 projector did not return a valid image token count');
  }
  return `<|image>${'<|image|>'.repeat(tokenCount)}<image|>`;
}

export function expandedGemma4AudioSequenceText(tokenCount) {
  if (!Number.isInteger(tokenCount) || tokenCount <= 0) {
    throw new Error('Gemma4 projector did not return a valid audio token count');
  }
  return `<|audio>${'<|audio|>'.repeat(tokenCount)}<audio|>`;
}

export function replaceMultimodalMarker(promptText, marker, replacementText, kind) {
  const count = promptText.split(marker).length - 1;
  if (count === 0) {
    if (replacementText.length !== 1) {
      throw new Error(`Prompt must contain one ${marker} marker per ${kind} input when using multiple ${kind} inputs.`);
    }
    return `${replacementText[0]}\n${promptText}`;
  }
  if (count !== replacementText.length) {
    throw new Error(`Prompt contains ${count} ${marker} marker(s), but ${replacementText.length} ${kind} input(s) were selected.`);
  }

  let idx = 0;
  return promptText.replaceAll(marker, () => replacementText[idx++]);
}

export function buildExpandedGemma4MultimodalPrompt(renderedPrompt, imageTokenCounts, audioTokenCounts) {
  let promptText = renderedPrompt;
  if (Array.isArray(imageTokenCounts) && imageTokenCounts.length > 0) {
    const replacementText = imageTokenCounts.map((count) => expandedGemma4ImageSequenceText(count));
    promptText = replaceMultimodalMarker(promptText, '<|image|>', replacementText, 'image');
  }
  if (Array.isArray(audioTokenCounts) && audioTokenCounts.length > 0) {
    const replacementText = audioTokenCounts.map((count) => expandedGemma4AudioSequenceText(count));
    promptText = replaceMultimodalMarker(promptText, '<|audio|>', replacementText, 'audio');
  }
  return promptText;
}

