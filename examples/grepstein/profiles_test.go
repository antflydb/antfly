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

package main

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"
)

func TestProcessingProfilesSelectInputsBeforePreparation(t *testing.T) {
	source := t.TempDir()
	writeCorpusFixture(t, filepath.Join(source, "evidence.pdf"), nativeGCSFixturePDF())
	writeCorpusFixture(t, filepath.Join(source, "recording.wav"), nativeTranscriptFixtureAudio())
	writeCorpusFixture(t, filepath.Join(source, "picture.png"), nativeImageFixture(t, 12))
	writeCorpusFixture(t, filepath.Join(source, "video.mp4"), []byte("raw-only video"))
	for _, name := range []string{"pdf", "transcription", "images"} {
		t.Run(name, func(t *testing.T) {
			state := t.TempDir()
			if err := corpusPrepareCmd([]string{"--profile", name, "--state", state, "--source", "test=" + source}); err != nil {
				t.Fatal(err)
			}
			records := testCorpusRecords(t, state)
			profile, _ := processingProfile(name)
			if len(records) != 1 || !profile.accepts(records[0].Document["mime_type"].(string)) {
				t.Fatalf("wrong selection: %+v", records)
			}
			if err := corpusPrepareCmd([]string{"--state", state, "--resume", "--profile", name}); err == nil {
				t.Fatal("resume accepted profile mutation")
			}
		})
	}
}

func TestTranscriptionUsesSharedNativeRecipeAndServerCredentials(t *testing.T) {
	ordinary, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, "", "", false, false)
	if err != nil {
		t.Fatal(err)
	}
	pdf, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, "", "", false, false, corpusIndexOptions{Profile: "pdf"})
	if err != nil {
		t.Fatal(err)
	}
	if corpusDescription(ordinary, 25) != corpusDescription(pdf, 25) {
		t.Fatal("default changed the PDF recipe")
	}
	audio, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, "https://inference.example/ai/v1", "", false, false, corpusIndexOptions{Profile: "transcription", InferenceSecret: "shared.token", SourceConnection: "originals"})
	if err != nil {
		t.Fatal(err)
	}
	if corpusDescription(pdf, 25) == corpusDescription(audio, 25) {
		t.Fatal("profile table identity was not fenced")
	}
	enrichments := audio[corpusTextIndex].(map[string]any)["enrichments"].([]any)
	producer := enrichments[0].(map[string]any)["producer"].(map[string]any)
	config := producer["config"].(map[string]any)
	transcriber := config["transcription"].(map[string]any)["transcriber"].(map[string]any)
	if config["route_preset"] != "explicit_only" || config["credentials"] != "originals" || transcriber["model"] != defaultTranscriberModel || transcriber["api_key"] != "${secret:shared.token}" || transcriber["api_url"] != "https://inference.example/ai/v1" {
		t.Fatalf("wrong recipe: %v", producer)
	}
	profile, _ := processingProfile("transcription")
	raw, _ := json.Marshal(nativeGrepConfigForProfile("https://instance.example", "speech", profile))
	if !strings.Contains(string(raw), `"purpose":"transcription"`) || !strings.Contains(string(raw), `"name":"transcript"`) {
		t.Fatal(string(raw))
	}
	for _, value := range []map[string]any{
		{"provider": "antfly", "model": "whisper", "timestamps": false},
		{"provider": "antfly", "model": "whisper", "api_key": "private-value"},
		{"provider": "antfly", "api_key": "${secret:safe}"},
		{"provider": "antfly", "model": "whisper", "api_url": "https://other.example/ai/v1"},
	} {
		file := filepath.Join(t.TempDir(), "transcriber.json")
		if err := atomicCorpusJSON(file, value); err != nil {
			t.Fatal(err)
		}
		if _, err := nativeTranscriptionConfig(file, "https://inference.example/ai/v1", "${secret:shared.token}"); err == nil {
			t.Fatalf("accepted unsafe/incomplete transcriber: %v", value)
		}
	}
	if _, err := processingProfile("caption"); err == nil {
		t.Fatal("enabled an unimplemented profile")
	}
}

func TestTranscriptQualificationChecksEveryUnitAndTimeSpan(t *testing.T) {
	source := "gs://originals/objects/sha256/" + strings.Repeat("a", 64) + ".wav?generation=123"
	for _, problem := range []string{"", "missing-time", "zero-duration", "gap", "tail", "split", "empty-text", "missing-unit", "missing-hits", "provider-error"} {
		t.Run(problem, func(t *testing.T) {
			requests := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests++
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				if requests == 2 {
					cursor, ok := body["search_after"].([]any)
					if body["remote_snapshot"] != "recording-cut" || !ok || len(cursor) != 2 || cursor[1] != "unit99" {
						t.Errorf("bad continuation: %v", body)
					}
				}
				start, end := 0, 100
				if requests == 2 {
					start, end = 100, 129
				}
				hits := []any{}
				for i := start; i < end; i++ {
					span := map[string]any{"start_ms": 0, "end_ms": 1000, "char_start": 0, "char_end": 5}
					text := "hello"
					if problem == "missing-time" {
						delete(span, "start_ms")
					}
					switch problem {
					case "zero-duration":
						span["end_ms"] = 0
					case "gap":
						span["char_start"] = 1
					case "tail":
						text = "hello world"
					case "split":
						text = "hellé"
					}
					if problem == "empty-text" {
						text = ""
					}
					hits = append(hits, map[string]any{"_id": fmt.Sprintf("unit%d", i), "_sort": []string{fmt.Sprint(i), fmt.Sprintf("unit%d", i)}, "_source": map[string]any{"text": text, "provenance": map[string]any{"source_url": source, "transcript_used": true, "transcript_spans": []any{span}}}})
				}
				if problem == "missing-unit" && requests == 2 {
					hits = nil
				}
				status := 200
				if problem == "provider-error" {
					status = 503
				}
				page := map[string]any{"remote_snapshot": "recording-cut", "status": status, "hits": map[string]any{"hits": hits}}
				if problem == "missing-hits" {
					delete(page, "hits")
				}
				json.NewEncoder(w).Encode(map[string]any{"responses": []any{page}})
			}))
			defer server.Close()
			segments, err := qualifyMediaUnits(context.Background(), server.Client(), server.URL, "recording", source, 129, testProcessingProfile(t, "transcription"))
			if problem == "" {
				if err != nil || segments != 129 || requests != 2 {
					t.Fatalf("qualification segments=%d requests=%d err=%v", segments, requests, err)
				}
			} else if err == nil {
				t.Fatal("accepted incomplete timestamp inventory")
			}
		})
	}
}

func TestPublishMediaLocatorUsesImmutableGCSIdentity(t *testing.T) {
	for _, profile := range []string{"transcription", "images"} {
		t.Run(profile, func(t *testing.T) { testPublishMediaLocator(t, profile) })
	}
}
func testPublishMediaLocator(t *testing.T, profile string) {
	source, state := t.TempDir(), t.TempDir()
	data := nativeTranscriptFixtureAudio()
	name, mime, suffix := "recording.wav", "audio/wav", ".wav"
	if profile == "images" {
		data = nativeImageFixture(t, 12)
		name, mime, suffix = "picture.png", "image/png", ".png"
	}
	writeCorpusFixture(t, filepath.Join(source, name), data)
	if err := corpusPrepareCmd([]string{"--profile", profile, "--state", state, "--source", "test=" + source}); err != nil {
		t.Fatal(err)
	}
	records := testCorpusRecords(t, state)
	raw, _ := json.Marshal(records[0].Document["metadata"].(map[string]any)["source_locator"])
	var loc sourceLocator
	if err := json.Unmarshal(raw, &loc); err != nil {
		t.Fatal(err)
	}
	var cfg corpusConfig
	if err := readCorpusJSON(filepath.Join(state, "sources.json"), &cfg); err != nil {
		t.Fatal(err)
	}
	store := newCorpusStore(cfg)
	defer store.Close()
	checksum := md5.Sum(data)
	client := &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if r.Method == "GET" {
			return response(404, ""), nil
		}
		body, _ := io.ReadAll(r.Body)
		if r.Header.Get("Content-Type") != mime || !bytes.Equal(body, data) || r.URL.Query().Get("ifGenerationMatch") != "0" {
			t.Error("audio source was transformed or uploaded without its precondition")
		}
		return response(200, fmt.Sprintf(`{"generation":"77","size":%q,"md5Hash":%q}`, fmt.Sprint(len(data)), base64.StdEncoding.EncodeToString(checksum[:]))), nil
	})}
	locator, version, err := publishLocator(client, store, "originals", loc)
	if err != nil {
		t.Fatal(err)
	}
	uri, err := url.Parse(locator)
	if err != nil || !validProcessingLocator(uri) || !strings.HasSuffix(version, ":77") || !strings.Contains(locator, suffix+"?generation=77") {
		t.Fatalf("invalid immutable audio identity: %s %s %v", locator, version, err)
	}
	if validOriginalLocator(uri, "originals") {
		t.Fatal("audio widened the public PDF-only delivery gate")
	}
}

func TestImageProfileNativeGrounding(t *testing.T) {
	config := filepath.Join(t.TempDir(), "reader.json")
	if err := atomicCorpusJSON(config, map[string]any{"provider": "antfly", "model": imageFixtureModel, "max_tokens": 8192}); err != nil {
		t.Fatal(err)
	}
	indexes, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, "https://inference.example", config, false, false, corpusIndexOptions{Profile: "images", SourceConnection: "gcs", InferenceSecret: "inference.key"})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(indexes)
	for _, part := range []string{"grounding", "explicit_only", "image", "${secret:inference.key}"} {
		if !bytes.Contains(raw, []byte(part)) {
			t.Fatalf("missing native setting %s: %s", part, raw)
		}
	}
	if _, err := corpusIndexes("", "", "", "", false, false, corpusIndexOptions{Profile: "images"}); err == nil {
		t.Fatal("missing image reader accepted")
	}
	for _, invalid := range []map[string]any{
		{"provider": "openai", "model": imageFixtureModel},
		{"provider": "antfly", "model": "whisper-small"},
		{"provider": "antfly", "model": imageFixtureModel, "prompt": "Describe this picture"},
	} {
		if err := atomicCorpusJSON(config, invalid); err != nil {
			t.Fatal(err)
		}
		if _, err := corpusIndexes("", "", "", config, false, false, corpusIndexOptions{Profile: "images"}); err == nil {
			t.Fatalf("accepted incompatible grounding reader: %v", invalid)
		}
	}
	profile, _ := processingProfile("images")
	binding, _ := json.Marshal(nativeGrepConfigForProfile("https://cloud.example", "pictures", profile))
	if !bytes.Contains(binding, []byte(`"name":"grounded"`)) || !bytes.Contains(binding, []byte(`"purpose":"caption"`)) || !bytes.Contains(binding, []byte(`"generated":true`)) {
		t.Fatal(string(binding))
	}
	for _, item := range []struct {
		text  string
		valid bool
	}{
		{"![image](0,12,825,950) Disk\n![footer](892,968,992,989)\tAB123456", true},
		{"![image](1,2,3,4)body", false},
		{"![image](1,2,3,4) ![text](0,1,2,3) other", false},
		{"![image](1,10,1000,952) Hard drive\n![footer](0,952,1000,1000)\nID", true},
		{"![image](1,10,1000,952)hard drive", false},
		{"![image](1,10,1000,952) car ![unknown](0,1,2,3)", false},
		{imageFixtureGrounding, true}, {"unstructured description", false},
		{"![image](0,0,1001,1000)\nDescription", false},
		{"![image](10,0,1,1000)\nDescription", false},
		{"![image](0,0,1000,1000)", false},
		{"![unknown](0,0,1000,1000)\nDescription", false},
	} {
		blocks, err := validateGroundedImage(item.text)
		if (err == nil) != item.valid || (item.valid && blocks != 2) {
			t.Fatalf("%q: blocks=%d err=%v", item.text, blocks, err)
		}
	}
}

func TestImageQualificationRequiresNativeGroundingEvidence(t *testing.T) {
	for _, problem := range []string{"", "unstructured", "missing-reader", "wrong-source", "empty"} {
		t.Run(problem, func(t *testing.T) {
			text, source, used := imageFixtureGrounding, "gs://originals/picture.png?generation=1", true
			if problem == "unstructured" {
				text = "A red vehicle"
			}
			if problem == "empty" {
				text = ""
			}
			if problem == "missing-reader" {
				used = false
			}
			if problem == "wrong-source" {
				source = "gs://other/private.png"
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "hits": map[string]any{"hits": []any{map[string]any{"_id": "image-unit", "_source": map[string]any{"text": text, "provenance": map[string]any{"source_url": source, "ocr_used": used}}}}}}}})
			}))
			defer server.Close()
			blocks, err := qualifyMediaUnits(context.Background(), server.Client(), server.URL, "picture", "gs://originals/picture.png?generation=1", 1, testProcessingProfile(t, "images"))
			if (err == nil) != (problem == "") || (err == nil && blocks != 2) {
				t.Fatalf("blocks=%d err=%v", blocks, err)
			}
		})
	}
}

func testProcessingProfile(t *testing.T, name string) corpusProfile {
	t.Helper()
	profile, err := processingProfile(name)
	if err != nil {
		t.Fatal(err)
	}
	return profile
}
func TestTranscriberSecretFlagOverridesBothAuthSpellings(t *testing.T) {
	for _, key := range []string{"api_key", "bearer_token"} {
		t.Run(key, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "stt.json")
			if err := atomicCorpusJSON(path, map[string]any{"provider": "antfly", "model": defaultTranscriberModel, key: "${secret:old}"}); err != nil {
				t.Fatal(err)
			}
			recipe, err := nativeTranscriptionConfig(path, "https://shared.example/ai/v1", "${secret:new}")
			if err != nil {
				t.Fatal(err)
			}
			cfg := recipe["transcription"].(map[string]any)["transcriber"].(map[string]any)
			if cfg["api_key"] != "${secret:new}" || cfg["bearer_token"] != nil {
				t.Fatalf("conflicting authentication: %v", cfg)
			}
		})
	}
}
func TestAMRIsPreservedButNotSelectedForNativeTranscription(t *testing.T) {
	source, state := t.TempDir(), t.TempDir()
	writeCorpusFixture(t, filepath.Join(source, "recording.amr"), []byte("#!AMR\n"))
	writeCorpusFixture(t, filepath.Join(source, "recording.wav"), nativeTranscriptFixtureAudio())
	if err := corpusPrepareCmd([]string{"--profile", "transcription", "--state", state, "--source", "test=" + source}); err != nil {
		t.Fatal(err)
	}
	rows := testCorpusRecords(t, state)
	if len(rows) != 1 || rows[0].Document["mime_type"] != "audio/wav" {
		t.Fatalf("unsupported recording selected: %v", rows)
	}
	if originalMIME("recording.amr") == "" {
		t.Fatal("AMR raw preservation was removed")
	}
}

func TestQualificationDispatchUsesSavedProfile(t *testing.T) {
	for _, name := range []string{"transcription", "pdf", "not-registered"} {
		t.Run(name, func(t *testing.T) {
			state := t.TempDir()
			row := corpusRecord{ID: "picture", Document: map[string]any{"mime_type": "image/png", "url": "gs://originals/objects/sha256/" + strings.Repeat("a", 64) + ".png?generation=1", "version": strings.Repeat("a", 64) + ":1", "metadata": map[string]any{}}}
			writeAppendState(t, state, []corpusRecord{row}, corpusConfig{Profile: name})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !strings.Contains(r.URL.Path, "/indexes/") {
					t.Errorf("mismatched profile reached extraction: %s", r.URL.Path)
				}
				fmt.Fprint(w, `{"status":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}},"shard_status":{"one":{"milestones":{"complete":{"reached":true},"queryable":{"reached":true}}}}}`)
			}))
			defer server.Close()
			q, err := qualifyCorpus(server.Client(), server.URL+"/tables/pictures", state)
			if err == nil || !strings.Contains(err.Error(), "profile") || q.Complete {
				t.Fatalf("profile %s: q=%+v err=%v", name, q, err)
			}
		})
	}
}

func TestCandidateEvidence(t *testing.T) {
	const id = "doj-03:EFTA00004898.pdf:p0000026"
	for _, tc := range []struct {
		text string
		ok   bool
	}{
		{"heading\nEFTA00004931", true},
		{"ordinary punctuation![aside] EFTA00004931", true},
		{"  ![A camera outdoors]\nEFTA00004931", false},
		{"EFTA00004931\r\n\t![Top Image: generated]", false},
		{"![Two people\nby a door]\nEFTA00004931", false},
		{"![Image Description: generated] EFTA00004931", false},
		{"![label](generated) EFTA00004931", false},
		{"EFTA0004931", false},
		{"EFTA000049310", false},
		{"EFT A00004931", false},
		{"<FiGuRe>description</figure> EFTA00004931", false},
		{"", false},
	} {
		if err := candidateEvidence(id, 9, tc.text); (err == nil) != tc.ok {
			t.Errorf("%q: %v", tc.text, err)
		}
	}
	if err := candidateEvidence("ordinary", 1, ""); err != nil {
		t.Fatal(err)
	}
}

func TestCaptionQualification(t *testing.T) {
	digest := strings.Repeat("b", 64)
	source := "gs://originals/" + digest + ".pdf?generation=1"
	for _, problem := range []string{"", "verified", "offset", "failed", "unbound", "selector", "null-revision", "empty-revision", "bad-revision", "attempt", "missing", "count", "null", "digest", "no-digest"} {
		t.Run(problem, func(t *testing.T) {
			page := func(n int, method, state, text string) map[string]any {
				return map[string]any{"_id": method, "_source": map[string]any{"text": text, "provenance": map[string]any{"source_sha256": digest, "source_url": source, "page_number": n, "method": method, "ocr_attempted": method != "visual_skipped", "extraction_status": state}}}
			}
			good := page(1, "visual_description", "completed", "Car")
			prov := good["_source"].(map[string]any)["provenance"].(map[string]any)
			prov["ocr_used"] = true
			prov["reader_model"] = "lightonai/LightOnOCR-3-4B:safetensors"
			prov["reader_revision"] = strings.Repeat("a", 40)
			region := map[string]any{"bbox": []int{1, 1, 12, 45}, "span": []int{0, 3}}
			prov["text_regions"] = []any{region}
			state := "completed_no_text"
			attempts := 2
			switch problem {
			case "attempt":
				prov["ocr_attempted"] = false
			case "missing":
				delete(prov, "ocr_attempted")
			case "count":
				attempts++
			case "null":
				region["span"] = []any{nil, 3}
			case "digest":
				prov["source_sha256"] = strings.Repeat("c", 64)
			case "no-digest":
				delete(prov, "source_sha256")
			case "verified":
				prov["quality"] = map[string]bool{"human_verified": true}
			case "offset":
				region["span"] = []int{0, 4}
			case "failed":
				state = "failed_ocr"
			case "unbound":
				delete(prov, "reader_model")
			case "bad-revision":
				prov["reader_revision"] = "latest"
			case "null-revision":
				prov["reader_revision"] = nil
			case "empty-revision":
				prov["reader_revision"] = ""
			case "selector":
				delete(prov, "reader_revision")
			}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				hits := []any{good, page(2, "visual_skipped", "", ""), page(3, "visual_abstained", state, "")}
				json.NewEncoder(w).Encode(map[string]any{"responses": []any{map[string]any{"status": 200, "hits": map[string]any{"hits": hits}}}})
			}))
			defer server.Close()
			count, err := walkQualifiedUnits(context.Background(), server.Client(), server.URL, "test", source, 3, captionProfile(), "document_units_captions_v1", nil, attempts, true)
			if (err == nil) != (problem == "" || problem == "selector" || problem == "null-revision") || err == nil && count != 1 {
				t.Fatalf("count=%d err=%v", count, err)
			}
		})
	}
}

func TestCaptionIdentityBudget(t *testing.T) {
	for _, n := range []int{0, 40, 64} {
		rev := strings.Repeat("b", n)
		size := 512
		if n > 0 {
			size -= n + 1
		}
		model := strings.Repeat("m", size)
		if !validCaptionIdentity(model, rev) || validCaptionIdentity(model+"x", rev) {
			t.Fatalf("wrong boundary for %d-byte revision", n)
		}
	}
	for _, model := range []string{"", "org/m\x00", "a\vb", "a\x7fb", "a@b"} {
		if validCaptionIdentity(model, "") {
			t.Errorf("accepted invalid model %q", model)
		}
	}
}
