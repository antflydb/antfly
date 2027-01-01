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
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/jpeg"
	"image/png"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Metadata repair commits at write visibility. If publication is still
// catching up, repeat the read from a new snapshot. Keep incomplete
// sources, access errors and interrupted scans visible to the caller.
func nativeGrepJSON(ctx context.Context, root, binary string, args ...string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for {
		cmd := exec.CommandContext(ctx, binary, args...)
		cmd.Dir = root
		cmd.Env = append(os.Environ(), "XDG_CACHE_HOME="+filepath.Join(root, "grep-cache"))
		out, err := cmd.Output()
		var exit *exec.ExitError
		if !errors.As(err, &exit) {
			return out, err
		}
		if exit.ExitCode() != 2 || !grepCoverageMoved(out) {
			return append(out, exit.Stderr...), err
		}
		select {
		case <-ctx.Done():
			return append(out, exit.Stderr...), ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func grepCoverageMoved(out []byte) bool {
	moved := false
	dec := json.NewDecoder(bytes.NewReader(out))
	for {
		var event struct {
			Type, Reason string
			Observation  struct {
				SourceComplete bool   `json:"source_complete"`
				Target         uint64 `json:"target_revision"`
				Published      uint64 `json:"published_revision"`
				Complete       bool
			}
			Stats struct {
				ScanComplete bool `json:"scan_complete"`
				Errors       int
			}
		}
		if dec.Decode(&event) != nil {
			return false
		}
		switch event.Type {
		case "error":
			return false
		case "coverage":
			o := event.Observation
			if event.Reason != "observation_changed" && event.Reason != "source_incomplete" {
				return false
			}
			// These single-stream scans can start before the source is
			// ready. Require the final observation to show complete source
			// coverage and either publication lag or a completed transition.
			moved = o.SourceComplete && (o.Published < o.Target ||
				(event.Reason == "observation_changed" && o.Complete && o.Published == o.Target))
		case "summary":
			return moved && event.Stats.ScanComplete && event.Stats.Errors == 0 && dec.Decode(new(any)) == io.EOF
		}
	}
}

func TestGrepCoverageMoved(t *testing.T) {
	const changed = `{"type":"coverage","reason":"observation_changed","observation":{"target_revision":6,"published_revision":6,"source_complete":true,"complete":true}}` + "\n"
	const pending = `{"type":"coverage","reason":"source_incomplete","observation":{"target_revision":6,"published_revision":5,"source_complete":true,"complete":false}}` + "\n"
	const summary = `{"type":"summary","stats":{"scan_complete":true,"errors":0}}`
	incomplete := strings.Replace(pending, "true", "false", 1)
	for _, out := range []string{changed + summary, pending + summary, pending + changed + summary, incomplete + changed + summary} {
		if !grepCoverageMoved([]byte(out)) {
			t.Fatalf("missed publication during a complete scan: %s", out)
		}
	}
	for _, out := range []string{
		changed,
		changed + `{"type":"error"}` + "\n" + summary,
		changed + `{"type":"summary","stats":{"scan_complete":false}}`,
		changed + `{"type":"summary","stats":{"scan_complete":true,"errors":1}}`,
		strings.Replace(changed, "observation_changed", "source_incomplete", 1) + summary,
		incomplete + summary,
		changed + incomplete + summary,
		strings.Replace(pending, "source_incomplete", "unknown", 1) + summary,
		changed + summary + "\ninvalid",
	} {
		if grepCoverageMoved([]byte(out)) {
			t.Fatalf("would retry failed or incomplete grep: %s", out)
		}
	}
}

// Runs the real standalone, storage owner, GCS JSON client, PDF extractor and
// artifact indexes. Google storage and remote inference use loopback fixtures;
// this does not qualify GKE identity exchange or real-model output quality.
func TestLocalNativeGCSExtraction(t *testing.T) {
	for _, ocr := range []bool{false, true} {
		t.Run(fmt.Sprintf("ocr=%t", ocr), func(t *testing.T) { testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{OCR: ocr}) })
	}
}

func TestLocalNativeGCSExecutionPolicy(t *testing.T) {
	testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{OCR: true, PolicyRetry: true})
}

func TestLocalNativeGCSTranscription(t *testing.T) {
	t.Run("openai", func(t *testing.T) {
		testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{Profile: "transcription"})
	})
	t.Run("antfly", func(t *testing.T) {
		testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{Profile: "transcription", HostedSTT: true})
	})
	t.Run("antfly-framed", func(t *testing.T) {
		testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{Profile: "transcription", HostedSTT: true, FramedSTT: true})
	})
}
func TestLocalNativeGCSImages(t *testing.T) {
	t.Run("png", func(t *testing.T) { testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{Profile: "images"}) })
	t.Run("jpeg", func(t *testing.T) {
		testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{Profile: "images", JPEG: true})
	})
}

func nativeImageFixture(t *testing.T, variant uint8, asJPEG ...bool) []byte {
	t.Helper()
	picture := image.NewRGBA(image.Rect(0, 0, 32, 32))
	picture.Set(0, 0, color.RGBA{R: variant, A: 255})
	var data bytes.Buffer
	if len(asJPEG) > 0 && asJPEG[0] {
		if err := jpeg.Encode(&data, picture, &jpeg.Options{Quality: 90}); err != nil {
			t.Fatal(err)
		}
	} else if err := png.Encode(&data, picture); err != nil {
		t.Fatal(err)
	}
	return data.Bytes()
}

func TestLocalNativeGCSGroundedLoad(t *testing.T) {
	testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{OCR: true, GroundedLoad: true})
}

func TestLocalNativeGCSMigration(t *testing.T) {
	testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{OCR: true, Migration: true})
}

type nativeCorpusSmokeOptions struct {
	Search                                                     bool
	Migration                                                  bool
	Profile                                                    string
	OCR, HostedSTT, JPEG, FramedSTT, PolicyRetry, GroundedLoad bool
}

func testLocalNativeGCSExtraction(t *testing.T, options nativeCorpusSmokeOptions) {
	speech, pictures := options.Profile == "transcription", options.Profile == "images"
	ocr, hostedSTT, jpegInput := options.OCR, options.HostedSTT, options.JPEG
	profile, extension, mime := "pdf", ".pdf", "application/pdf"
	if speech {
		profile, extension, mime = "transcription", ".wav", "audio/wav"
	}
	if pictures {
		profile, extension, mime = "images", ".png", "image/png"
		if jpegInput {
			extension, mime = ".jpg", "image/jpeg"
		}
	}
	binary := os.Getenv("ANTFLY_GREPSTEIN_E2E_BINARY")
	if binary == "" {
		t.Skip("set ANTFLY_GREPSTEIN_E2E_BINARY to the native Antfly binary")
	}
	t.Setenv("ANTFLY_API_KEY", "")
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Minute)
	defer cancel()
	root := t.TempDir()
	pdf := nativeGCSFixturePDF()
	if ocr {
		pdf = createMinimalPDF()
		if options.GroundedLoad {
			// Painted content with no text layer must reach the reader even
			// when the content-aware router can skip an empty page.
			pdf = nativeContentPDF("0.3 g 25 120 530 510 re f 0.6 g 65 270 220 500 re f")
		}
	}
	newPDF := bytes.Replace(nativeGCSFixturePDF(), []byte("evidence"), []byte("appendix"), -1)
	if speech {
		pdf = nativeTranscriptFixtureAudio()
		newPDF = append([]byte(nil), pdf...)
		newPDF[len(newPDF)-1] = 1
	}
	if pictures {
		pdf, newPDF = nativeImageFixture(t, 12, jpegInput), nativeImageFixture(t, 230, jpegInput)
	}
	newDigest := fmt.Sprintf("%x", sha256.Sum256(newPDF))
	newKey := "objects/sha256/" + newDigest + extension
	var ocrCalls atomic.Int64
	readerServer := nativeAppendReaderFixture(t, &ocrCalls, pictures || options.GroundedLoad)
	digest := fmt.Sprintf("%x", sha256.Sum256(pdf))
	key := "objects/sha256/" + digest + extension
	objects := map[string][]byte{key: pdf, newKey: newPDF}
	var searchKeys []string
	if options.Search {
		for _, title := range []string{"Eric Trump Palm Beach flights", "Trump called Eric Manhattan flight", "Eric Palm Beach", "Trump flight"} {
			data := nativeTextPDF(title)
			k := fmt.Sprintf("objects/sha256/%x.pdf", sha256.Sum256(data))
			objects[k] = data
			searchKeys = append(searchKeys, k)
		}
	}
	var reads atomic.Int64
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		k, ok := strings.CutPrefix(r.URL.Path, "/storage/v1/b/e2e-originals/o/")
		content := objects[k]
		if r.Method != "GET" || !ok || content == nil || r.URL.Query().Get("alt") != "media" || r.Header.Get("Authorization") != "Bearer local-gcs-e2e-token" {
			http.Error(w, "invalid scoped GCS request", 403)
			return
		}
		generation := r.URL.Query().Get("generation")
		if generation != "123" && generation != "124" {
			http.Error(w, "immutable generation required", 400)
			return
		}
		reads.Add(1)
		w.Header().Set("x-goog-generation", "123")
		w.Header().Set("Content-Type", mime)
		w.Header().Set("Content-Length", strconv.Itoa(len(content)))
		w.Write(content)
	}))
	t.Cleanup(provider.Close)
	config := map[string]any{
		"remote_content":   map[string]any{"security": map[string]any{"block_private_ips": false, "allowed_hosts": []string{"127.0.0.1"}, "max_download_size_bytes": 64 << 20}},
		"secrets":          map[string]any{"native": map[string]any{"name": "native", "path": filepath.Join(root, "secrets.json")}, "environment": true},
		"inference":        map[string]any{"models_dir": filepath.Join(root, "models")},
		"public_inference": map[string]any{"enabled": false},
		"connections":      map[string]any{"gcs-e2e": map[string]any{"kind": "external_io", "capabilities": []string{"content.fetch"}, "external_io": map[string]any{"protocol": "gcs", "buckets": []string{"e2e-originals"}, "prefix": "objects/sha256", "endpoint": provider.URL + "/storage/v1", "credentials": map[string]any{"source": "bearer_token", "bearer_token": "${secret:antfly.e2e.gcs.token}"}}}},
	}
	configPath := filepath.Join(root, "antfly.json")
	if err := atomicCorpusJSON(configPath, config); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	listener.Close()
	logPath := filepath.Join(root, "server.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	command := exec.CommandContext(ctx, binary, "standalone", "--config", configPath, "--host", "127.0.0.1", "--port", strconv.Itoa(port), "--data-dir", filepath.Join(root, "data"), "--control-tick-ms", "5", "--health", "false", "--auth", "false")
	command.Dir = root
	command.Env = append(os.Environ(), "ANTFLY_E2E_GCS_TOKEN=local-gcs-e2e-token", "ANTFLY_E2E_STT_KEY=local-stt-e2e-token")
	command.Stdout = logFile
	command.Stderr = logFile
	if err := command.Start(); err != nil {
		logFile.Close()
		t.Fatal(err)
	}
	done := make(chan struct{})
	var processErr error
	go func() { processErr = command.Wait(); close(done) }()
	t.Cleanup(func() {
		command.Process.Signal(os.Interrupt)
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			command.Process.Kill()
			<-done
		}
		logFile.Close()
		if t.Failed() {
			data, _ := os.ReadFile(logPath)
			if len(data) > 24000 {
				data = append(append(data[:12000:12000], []byte("\n...\n")...), data[len(data)-12000:]...)
			}
			t.Logf("native server log:\n%s", data)
		}
	})
	endpoint := fmt.Sprintf("http://127.0.0.1:%d/db/v1", port)
	client := &http.Client{Timeout: 10 * time.Second}
	ready := false
	for started := time.Now(); time.Since(started) < 90*time.Second; {
		select {
		case <-done:
			t.Fatalf("native server exited: %v", processErr)
		default:
		}
		if _, err := corpusRequestWithContext(ctx, client, "GET", endpoint+"/tables", nil); err == nil {
			ready = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatal("local native server did not become ready")
	}
	readerConfig, inferenceURL := "", ""
	if ocr || pictures {
		readerConfig = filepath.Join(root, "reader.json")
		inferenceURL = readerServer.URL
		model := "e2e-reader"
		if options.Migration || options.GroundedLoad {
			model = "test/e2e-reader@" + strings.Repeat("a", 40)
		}
		if pictures {
			model = imageFixtureModel
		}
		if err := atomicCorpusJSON(readerConfig, map[string]any{"provider": "antfly", "model": model, "max_tokens": 8192}); err != nil {
			t.Fatal(err)
		}
	}
	transcriberConfig, inferenceSecret := "", ""
	if speech {
		transcriber := nativeAppendTranscriberFixture(t, &ocrCalls, hostedSTT, options.FramedSTT)
		if hostedSTT {
			inferenceURL = transcriber.URL
			inferenceSecret = "antfly.e2e.stt.key"
		} else {
			transcriberConfig = filepath.Join(root, "transcriber.json")
			if err := atomicCorpusJSON(transcriberConfig, map[string]any{"provider": "openai", "model": "whisper-1", "base_url": transcriber.URL + "/v1", "api_key": "${secret:antfly.e2e.stt.key}"}); err != nil {
				t.Fatal(err)
			}
		}
	}
	indexes, err := corpusIndexes(DefaultEmbeddingModel, DefaultAutographModel, inferenceURL, readerConfig, false, false, corpusIndexOptions{SourceConnection: "gcs-e2e", Profile: profile, TranscriberConfig: transcriberConfig, InferenceSecret: inferenceSecret})
	if err != nil {
		t.Fatal(err)
	}
	tableURL := endpoint + "/tables/gcs_e2e"
	source := "gs://e2e-originals/" + key + "?generation=123"
	indexedAt := time.Now().Unix()
	document := map[string]any{"url": source, "original_url": source, "filename": "evidence" + extension, "mime_type": mime, "version": digest + ":123", "indexed_at": indexedAt, "permissions": map[string]any{"public": false, "readers": []string{"user:self"}}, "metadata": map[string]any{"page_start": 1, "page_end": 1, "source_locator": map[string]any{"modified": json.Number("1794400000000000001")}}}
	legacyPDF := ocr && !options.PolicyRetry && !options.GroundedLoad
	if legacyPDF {
		delete(document, "indexed_at")
		delete(document, "permissions")
	}
	record := corpusRecord{ID: "evidence", Document: document}
	manifest, _ := json.Marshal(record)
	manifest = append(manifest, '\n')
	count := 1
	if options.Search {
		manifest = nil
		count = len(searchKeys)
		for i, k := range searchKeys {
			doc := maps.Clone(document)
			uri := "gs://e2e-originals/" + k + "?generation=123"
			id := string(rune('A' + i))
			doc["url"], doc["original_url"], doc["filename"], doc["version"] = uri, uri, id+".pdf", strings.TrimSuffix(filepath.Base(k), ".pdf")+":123"
			raw, err := json.Marshal(corpusRecord{ID: id, Document: doc})
			if err != nil {
				t.Fatal(err)
			}
			manifest = append(append(manifest, raw...), '\n')
		}
	}
	manifestHash := fmt.Sprintf("%x", sha256.Sum256(manifest))
	if err := os.WriteFile(filepath.Join(root, "published.ndjson"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	if err := atomicCorpusJSON(filepath.Join(root, "publication.json"), map[string]any{"sha256": manifestHash, "records": count}); err != nil {
		t.Fatal(err)
	}
	// Exercise the real table/configuration binding and durable load checkpoint,
	// rather than inserting rows through a test-only shortcut.
	if err := atomicCorpusJSON(filepath.Join(root, "prepare.json"), corpusProgress{Complete: true, Records: count}); err != nil {
		t.Fatal(err)
	}
	if err := atomicCorpusJSON(filepath.Join(root, "sources.json"), corpusConfig{Profile: profile, IndexedAt: indexedAt, PagesPerRecord: 25}); err != nil {
		t.Fatal(err)
	}
	commonArgs := []string{"--url", endpoint, "--table", "gcs_e2e", "--source-connection", "gcs-e2e", "--reader-config", readerConfig, "--transcriber-config", transcriberConfig, "--inference-secret", inferenceSecret, "--inference-url", inferenceURL}
	if options.GroundedLoad {
		commonArgs = append(commonArgs, "--grounding", "--recovery-model", "test/recovery@"+strings.Repeat("b", 40))
	}
	loadArgs := append([]string{"--state", root}, commonArgs...)
	createArgs := append(append([]string{}, loadArgs...), "--create-table")
	if !pictures && !ocr && !hostedSTT {
		createArgs = append(createArgs, "--substring-index")
	}
	if err := corpusLoadCmd(createArgs); err != nil {
		t.Fatalf("native corpus load: %v", err)
	}
	if err := corpusLoadCmd(loadArgs); err != nil {
		t.Fatalf("native corpus resume: %v", err)
	}
	var qualification extractionQualification
	var last error
	for started := time.Now(); time.Since(started) < 90*time.Second; {
		qualification, last = qualifyCorpus(client, tableURL, root)
		if last == nil || t.Failed() {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if last != nil || !qualification.Complete || (profile == "pdf" && int(qualification.Pages) != count) || (speech && (qualification.AudioRecords != 1 || qualification.TranscriptSegments != 2)) || (pictures && (qualification.ImageRecords != 1 || qualification.GroundedBlocks != 2)) {
		t.Fatalf("native GCS qualification: %+v %v", qualification, last)
	}
	if !options.PolicyRetry && !options.Search && !options.Migration {
		output := t.TempDir()
		if err := exportCmd([]string{"--state", root, "--url", endpoint, "--table", "gcs_e2e", "--output", output}); err != nil {
			t.Fatal("native export", err)
		}
		files, _ := filepath.Glob(filepath.Join(output, "*", reviewHash([]byte("evidence"))+".jsonl"))
		if len(files) != 1 {
			t.Fatal("missing unit export")
		}
		data, err := os.ReadFile(files[0])
		if err != nil || !bytes.Contains(data, []byte("Native GCS extraction evidence")) || bytes.Contains(data, []byte("gs://")) {
			t.Fatalf("invalid export %v %.400s", err, data)
		}
	}
	if options.Search {
		checkPassageSearch(t, client, tableURL)
		return
	}
	if options.Migration {
		t.Setenv("GREPSTEIN_COLLECTIONS", "")
		run := func(action, pipeline string, extra ...string) string {
			var out bytes.Buffer
			args := []string{"--action", action, "--pipeline", pipeline, "--url", endpoint, "--table", "gcs_e2e", "--state", root}
			deadline := time.Now().Add(time.Minute)
			for {
				err := runMigration(append(args, extra...), &out)
				if err == nil {
					return out.String()
				}
				// Candidate qualification can finish while the source index
				// is publishing. Only repeat its read-only preflight failure.
				if !errors.Is(err, errMigrationSourcePending) || time.Now().After(deadline) {
					t.Fatalf("%s: %v", action, err)
				}
				select {
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				case <-time.After(200 * time.Millisecond):
				}
			}
		}
		run("stage", "v2", "--reader-config", readerConfig, "--recovery-model", "test/recovery@"+strings.Repeat("b", 40), "--source-connection", "gcs-e2e", "--inference-url", inferenceURL)
		job := run("start", "v2")
		for i := 0; i < 6; i++ {
			var status struct {
				ID    uint64 `json:"job_id"`
				Phase string
			}
			if err := json.Unmarshal([]byte(job), &status); err != nil || status.ID == 0 {
				t.Fatal(job, err)
			}
			if status.Phase == "succeeded" {
				break
			}
			job = run("advance", "v2", "--job", strconv.FormatUint(status.ID, 10))
			if i == 5 {
				t.Fatal(job)
			}
		}
		candidate, _ := selectPipeline("v2")
		for _, attached := range []bool{false, true} {
			deadline := time.Now().Add(time.Minute)
			for {
				_, err := qualifyPipeline(ctx, client, tableURL, root, 2, candidate, attached)
				if err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("candidate attached=%v: %v", attached, err)
				}
				time.Sleep(200 * time.Millisecond)
			}
			if !attached {
				run("attach", "v2")
			}
		}
		run("promote", "v2", "--idempotency-key", "activate-v2")
		run("restore", "v1", "--expected-index", candidate.text, "--idempotency-key", "rollback")
		return
	}
	// Expand through a separate sealed catalog containing both the accepted
	// sample and one new PDF. Conditional insertion must never rewrite sample.
	beforeArtifact, err := corpusRequest(client, "GET", tableURL+"/documents/evidence/artifacts/"+corpusUnits+"?detail=raw", nil)
	if err != nil {
		t.Fatal(err)
	}
	var before struct {
		Generation uint64 `json:"generation"`
	}
	if err := json.Unmarshal(beforeArtifact, &before); err != nil || before.Generation == 0 {
		t.Fatal("missing accepted extraction generation", err)
	}
	readsBefore, callsBefore := reads.Load(), ocrCalls.Load()
	if (ocr || speech || pictures) && callsBefore != 1 {
		t.Fatalf("sample must actually OCR once, got %d", callsBefore)
	}
	appendState := t.TempDir()
	newSource := "gs://e2e-originals/" + newKey + "?generation=123"
	newDocument := make(map[string]any)
	for k, v := range document {
		newDocument[k] = v
	}
	newDocument["url"], newDocument["original_url"], newDocument["version"], newDocument["filename"] = newSource, newSource, newDigest+":123", "appendix"+extension
	writeAppendState(t, appendState, []corpusRecord{record, {ID: "appendix", Document: newDocument}}, corpusConfig{Profile: profile, IndexedAt: indexedAt, PagesPerRecord: 25})
	appendArgs := append([]string{"--state", appendState, "--append-only", "--accepted-state", root}, commonArgs...)
	if err := corpusLoadCmd(append(append([]string{}, appendArgs...), "--plan-only")); err != nil {
		t.Fatal("append preflight", err)
	}
	if reads.Load() != readsBefore || ocrCalls.Load() != callsBefore {
		t.Fatal("append planning triggered extraction")
	}
	if err := corpusLoadCmd(appendArgs); err != nil {
		t.Fatal("append load", err)
	}
	if err := corpusLoadCmd(appendArgs); err != nil {
		t.Fatal("append resume", err)
	}
	last = nil
	for started := time.Now(); time.Since(started) < 90*time.Second; {
		_, last = qualifyCorpus(client, tableURL, appendState)
		if last == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if last != nil {
		t.Fatal("append qualification", last)
	}
	afterArtifact, err := corpusRequest(client, "GET", tableURL+"/documents/evidence/artifacts/"+corpusUnits+"?detail=raw", nil)
	if err != nil {
		t.Fatal(err)
	}
	var after struct {
		Generation uint64 `json:"generation"`
	}
	if err := json.Unmarshal(afterArtifact, &after); err != nil || before.Generation != after.Generation {
		t.Fatal("append changed sample generation", err)
	}
	expectedCalls := callsBefore
	if speech || pictures {
		expectedCalls++
	}
	if ocrCalls.Load() != expectedCalls {
		t.Fatalf("append repeated sample OCR: %d -> %d", callsBefore, ocrCalls.Load())
	}
	if reads.Load() != readsBefore+1 {
		t.Fatalf("append fetched more than the new PDF: %d -> %d", readsBefore, reads.Load())
	}
	t.Log("append preserved sample extraction generation and OCR call count; only new PDF fetched")
	if legacyPDF {
		calls, fetches := ocrCalls.Load(), reads.Load()
		// "appendix" sorts before "evidence"; canary exactly the next row.
		plan, err := repairGrepMetadataPage(client, endpoint, "gcs_e2e", grepMetadataOptions{After: "appendix", Limit: 1})
		if err != nil || plan.NextAfter != "evidence" || plan.MissingIndexedAt != 1 || plan.MissingPermissions != 1 || plan.Patched != 0 {
			t.Fatalf("legacy metadata plan: %+v %v", plan, err)
		}
		opts := grepMetadataOptions{After: "appendix", Limit: 1, IndexedAt: indexedAt, Reader: "user:self", Apply: true}
		result, err := repairGrepMetadataPage(client, endpoint, "gcs_e2e", opts)
		if err != nil || result.Patched != 1 {
			t.Fatalf("legacy metadata repair: %+v %v", result, err)
		}
		result, err = repairGrepMetadataPage(client, endpoint, "gcs_e2e", opts)
		if err != nil || result.Patched != 0 || result.MissingPermissions != 0 || result.MissingIndexedAt != 0 {
			t.Fatalf("legacy metadata repair repeated a write: %+v %v", result, err)
		}
		// Repair the second published row before the unfiltered CLI smoke.
		opts.After = ""
		result, err = repairGrepMetadataPage(client, endpoint, "gcs_e2e", opts)
		if err != nil || result.Patched != 1 {
			t.Fatalf("repair legacy appendix: %+v %v", result, err)
		}
		raw, err := corpusRequest(client, "GET", tableURL+"/documents/evidence/artifacts/"+corpusUnits+"?detail=raw", nil)
		var settled struct{ Generation uint64 }
		if err != nil || json.Unmarshal(raw, &settled) != nil || settled.Generation != before.Generation || ocrCalls.Load() != calls || reads.Load() != fetches {
			t.Fatalf("grep metadata repair changed accepted extraction: %v, generation %d -> %d, OCR %d -> %d, fetches %d -> %d",
				err, before.Generation, settled.Generation, calls, ocrCalls.Load(), fetches, reads.Load())
		}
	}
	browserRecords := 2 // evidence and appendix
	if options.PolicyRetry {
		// Verify partial-corpus grep before recovering only incomplete work.
		testNativeExecutionPolicyRetry(t, ctx, client, tableURL, document, &ocrCalls)
		browserRecords++ // the recovered retry document is searchable too
	} else {
		query := map[string]any{"fields": []string{"text", "provenance"}, "hierarchy": map[string]any{"children": map[string]any{"level": "unit", "artifact": corpusUnits, "parent": map[string]any{"level": "source", "id": "evidence"}}}, "order_by": []any{map[string]any{"field": "_hierarchy.position"}}, "limit": 2}
		data, err := corpusRequestWithContext(ctx, client, "POST", tableURL+"/query", query)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Contains(data, []byte("Native GCS extraction evidence")) {
			t.Fatalf("missing actual PDF text: %s", data)
		}
		if reads.Load() < 1 {
			t.Fatal("artifact did not fetch from the GCS JSON API")
		}
		t.Logf("native GCS PDF fetch, actual text extraction and qualification passed (%d provider reads)", reads.Load())
		if grepBinary := os.Getenv("ANTFLY_GREPSTEIN_E2E_GREP_BINARY"); grepBinary != "" {
			grepBinary, err = filepath.Abs(grepBinary)
			if err != nil {
				t.Fatal(err)
			}
			if err := grepCmd([]string{"--state", root, "--url", endpoint, "--table", "gcs_e2e"}); err != nil {
				t.Fatal(err)
			}
			config := nativeGrepConfigForProfile(endpoint, "gcs_e2e", mustNativeProfile(t, profile))
			config["page_size"] = 1
			if err := atomicCorpusJSON(filepath.Join(root, "grep.json"), config); err != nil {
				t.Fatal(err)
			}
			// Exercise the public adapter against actual stored provenance and
			// readiness metadata as well as the direct table configuration.
			mux := http.NewServeMux()
			registerTraversal(mux, client, profile, explorerCollection{ID: profile, Profile: profile, tableURL: tableURL}, originalPipeline)
			proxy := httptest.NewServer(mux)
			defer proxy.Close()
			publicConfig := nativeGrepConfigForProfile(proxy.URL+"/v1", profile, mustNativeProfile(t, profile))
			publicConfig["page_size"] = 1
			path := filepath.Join(root, "public.json")
			if err := atomicCorpusJSON(path, publicConfig); err != nil {
				t.Fatal(err)
			}
			out, err := nativeGrepJSON(ctx, root, grepBinary, "--table-config", path, "--json", "Native GCS extraction")
			if err != nil || !bytes.Contains(out, []byte("platform.grepstein.io")) || (speech && !bytes.Contains(out, []byte("start_time_ms"))) || bytes.Contains(out, []byte("gs://")) {
				t.Fatalf("public traversal failed: %v\n%s", err, out)
			}
			if profile == "pdf" && !ocr {
				// A native identity-only lexical hit must carry the source key
				// needed to verify this match against the published PDF pages.
				cmd := exec.CommandContext(ctx, grepBinary, "--table-config", filepath.Join(root, "grep.json"), "-qF", "--trace", "evidence")
				cmd.Dir = root
				output, err := cmd.CombinedOutput()
				if err != nil || !bytes.Contains(output, []byte("artifact candidate verified_match=true")) {
					t.Fatalf("quiet grep did not verify a native index hit: %v\n%s", err, output)
				}
			}
			for _, stream := range []string{"extracted", "chunks"} {
				args := []string{"--table-config", filepath.Join(root, "grep.json"), "--json"}
				if stream == "chunks" {
					args = append(args, "--artifact", stream)
				}
				pattern := "Native GCS extraction"
				if pictures {
					pattern = "A red vehicle"
				}
				args = append(args, pattern)
				output, err := nativeGrepJSON(ctx, root, grepBinary, args...)
				if err != nil || !bytes.Contains(output, []byte(pattern)) {
					t.Fatalf("native grep %s failed: %v\n%s", stream, err, output)
				}
				if pictures && (!bytes.Contains(output, []byte("A red vehicle")) || !bytes.Contains(output, []byte(`"generated":true`))) {
					t.Fatalf("grep lost image description: %s", output)
				}
				if speech && !bytes.Contains(output, []byte("transcript_spans")) {
					t.Fatalf("native grep %s lost transcript timing: %s", stream, output)
				}
				for _, filename := range []string{"evidence" + extension, "appendix" + extension} {
					if !bytes.Contains(output, []byte(filename)) {
						t.Fatalf("native grep %s lost %s across one-record pages: %s", stream, filename, output)
					}
				}
			}
			if legacyPDF {
				config["principals"] = []string{"user:other"}
				deniedPath := filepath.Join(root, "grep-denied.json")
				if err := atomicCorpusJSON(deniedPath, config); err != nil {
					t.Fatal(err)
				}
				cmd := exec.CommandContext(ctx, grepBinary, "--table-config", deniedPath, "--json", "Native GCS extraction")
				cmd.Dir = root
				cmd.Env = append(os.Environ(), "XDG_CACHE_HOME="+filepath.Join(root, "grep-cache"))
				output, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ExitCode() != 1 || bytes.Contains(output, []byte(`"type":"match"`)) {
					t.Fatalf("legacy metadata repair did not enforce its private reader: %v\n%s", err, output)
				}
			}
			if reads.Load() != readsBefore+1 || ocrCalls.Load() != expectedCalls {
				t.Fatal("metadata repair or native grep reacquired or reprocessed the original")
			}
			t.Log("native default extraction and explicit chunk grep passed without reacquisition")
		}
	}
	testNativeExplorerBrowser(t, ctx, client, tableURL, profile, provider.URL, browserRecords)
	// Exercise owner-side policy failures and immutable-version rejection without
	// contaminating the successfully qualified source inventory.
	badURL := endpoint + "/tables/gcs_e2e_rejections"
	if _, err := corpusRequestWithContext(ctx, client, "POST", badURL, map[string]any{"num_shards": 1, "schema": corpusTableSchema(), "indexes": indexes}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		id, source, code string
		fetch            bool
	}{
		{"wrong_bucket", strings.Replace(source, "e2e-originals", "private-other", 1), "GcsConnectionNotFoundOrOutOfScope", false},
		{"wrong_prefix", strings.Replace(source, "objects/sha256/", "elsewhere/", 1), "GcsConnectionNotFoundOrOutOfScope", false},
		{"wrong_generation", strings.Replace(source, "generation=123", "generation=124", 1), "PreconditionFailed", true},
	} {
		before := reads.Load()
		row := map[string]any{}
		for k, v := range document {
			row[k] = v
		}
		row["url"] = test.source
		row["version"] = test.id
		if _, err := corpusRequestWithContext(ctx, client, "POST", badURL+"/batch", map[string]any{"inserts": map[string]any{test.id: row}, "sync_level": "write"}); err != nil {
			t.Fatal(err)
		}
		found := false
		for started := time.Now(); time.Since(started) < 60*time.Second; {
			raw, err := corpusRequestWithContext(ctx, client, "GET", badURL+"/documents/"+url.PathEscape(test.id)+"/artifacts/"+corpusUnits+"?detail=raw", nil)
			if err == nil {
				var artifact struct {
					Manifest string `json:"manifest_json"`
				}
				if json.Unmarshal(raw, &artifact) == nil {
					var state struct {
						Merge struct {
							Status string `json:"status"`
						} `json:"merge_plan"`
						Error struct {
							Code string `json:"code"`
						} `json:"last_error"`
					}
					if json.Unmarshal([]byte(artifact.Manifest), &state) == nil && state.Error.Code != "" {
						if state.Error.Code != test.code || state.Merge.Status != "failed" {
							t.Fatalf("%s: unexpected failure %s (merge=%s)", test.id, state.Error.Code, state.Merge.Status)
						}
						found = true
						break
					}
				}
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !found {
			t.Fatalf("%s: no terminal scoped/version failure", test.id)
		}
		if !test.fetch && reads.Load() != before {
			t.Fatalf("%s contacted storage outside scope", test.id)
		}
		if test.fetch && reads.Load() == before {
			t.Fatal("generation mismatch was not checked against the provider")
		}
	}
	t.Log("owner-side bucket/prefix denials and generation mismatch are terminal and scoped")
}

func nativeGCSFixturePDF() []byte { return nativeTextPDF("Native GCS extraction evidence") }
func nativeTextPDF(title string) []byte {
	// A complete digital-text page must pass the default native-text quality
	// policy. A short title alone intentionally needs OCR and cannot qualify.
	content := "BT /F1 12 Tf 40 700 Td (" + title + ") Tj\n" +
		"0 -18 Td (This digital document contains ordinary readable evidence text.) Tj\n" +
		"0 -18 Td (Its native units and chunks retain the original source identity.) Tj ET\n"
	return nativeContentPDF(content)
}

func nativeContentPDF(content string) []byte {
	objects := []string{"<< /Type /Catalog /Pages 2 0 R >>", "<< /Type /Pages /Kids [3 0 R] /Count 1 >>", "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 792] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>", "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>", fmt.Sprintf("<< /Length %d >>\nstream\n%sendstream", len(content), content)}
	var out bytes.Buffer
	out.WriteString("%PDF-1.4\n")
	offsets := []int{0}
	for i, object := range objects {
		offsets = append(offsets, out.Len())
		fmt.Fprintf(&out, "%d 0 obj\n%s\nendobj\n", i+1, object)
	}
	xref := out.Len()
	fmt.Fprintf(&out, "xref\n0 %d\n0000000000 65535 f \n", len(offsets))
	for _, offset := range offsets[1:] {
		fmt.Fprintf(&out, "%010d 00000 n \n", offset)
	}
	fmt.Fprintf(&out, "trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n", len(offsets), xref)
	return out.Bytes()
}

func nativeTranscriptFixtureAudio() []byte {
	data := make([]byte, 44+32000)
	copy(data, "RIFF")
	binary.LittleEndian.PutUint32(data[4:], uint32(len(data)-8))
	copy(data[8:], "WAVEfmt ")
	binary.LittleEndian.PutUint32(data[16:], 16)
	binary.LittleEndian.PutUint16(data[20:], 1)
	binary.LittleEndian.PutUint16(data[22:], 1)
	binary.LittleEndian.PutUint32(data[24:], 16000)
	binary.LittleEndian.PutUint32(data[28:], 32000)
	binary.LittleEndian.PutUint16(data[32:], 2)
	binary.LittleEndian.PutUint16(data[34:], 16)
	copy(data[36:], "data")
	binary.LittleEndian.PutUint32(data[40:], 32000)
	return data
}
func nativeAppendTranscriberFixture(t *testing.T, calls *atomic.Int64, hosted bool, framed ...bool) *httptest.Server {
	t.Helper()
	useFramed := len(framed) > 0 && framed[0]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer local-stt-e2e-token" {
			http.Error(w, "invalid STT credential", 403)
			return
		}
		if hosted && r.Method == "GET" && strings.Contains(r.URL.Path, "/models") {
			caps := map[string]any{"version": 4, "task": "transcribe", "input_modalities": []string{"audio"}, "accepted_mime_types": []string{"audio/wav"}, "input_granularity": "item", "output": "transcription", "result_cardinality": "one_per_request", "prompt_policy": "explicit", "borrowed_attachments": false, "framed_attachments": useFramed, "task_limits": map[string]any{"max_text_bytes_per_item": 65536, "max_input_tokens_per_item": 8192, "max_output_tokens_per_item": 8192, "max_candidates_per_request": nil, "max_schema_bytes": nil}, "batch": map[string]any{"mode": "serial_compatibility", "preferred_items": 1, "max_items": 1, "max_encoded_media_bytes": 67108864, "max_decoded_pixels": 0, "max_media_parts_per_item": 1, "per_item_failures": false}}
			json.NewEncoder(w).Encode(map[string]any{"transcribers": map[string]any{defaultTranscriberModel: map[string]any{"inputs": []string{"audio"}, "inference_capabilities": caps}}})
			return
		}
		expected := "/v1/audio/transcriptions"
		if hosted {
			expected = "/ai/v1/read"
		}
		if r.Method != "POST" || r.URL.Path != expected {
			http.Error(w, "invalid transcription route", 404)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil || (!hosted && !bytes.Contains(raw, []byte("whisper-1"))) || (hosted && !bytes.Contains(raw, []byte(defaultTranscriberModel))) {
			http.Error(w, "invalid audio form", 400)
			return
		}
		if hosted && useFramed {
			if r.Header.Get("Content-Type") != "application/vnd.antfly.attachments.v1" || len(raw) < 40 || string(raw[:8]) != "AFATT001" {
				t.Errorf("missing framed audio")
				http.Error(w, "invalid audio frame", 400)
				return
			}
			metadata := binary.LittleEndian.Uint64(raw[8:16])
			mime := binary.LittleEndian.Uint32(raw[24:28])
			data := binary.LittleEndian.Uint64(raw[32:40])
			if binary.LittleEndian.Uint32(raw[16:20]) != 1 || metadata > 65536 || mime > 1024 || data > 4<<20 || uint64(len(raw)) != 40+metadata+uint64(mime)+data {
				t.Errorf("invalid frame bounds")
				http.Error(w, "invalid audio frame", 400)
				return
			}
			start := 40 + int(metadata)
			end := start + int(mime)
			if string(raw[start:end]) != "audio/wav" || !bytes.HasPrefix(raw[end:], []byte("RIFF")) {
				t.Errorf("lost source MIME or bytes")
				http.Error(w, "invalid audio frame", 400)
				return
			}
		}
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if hosted {
			fmt.Fprintf(w, `{"object":"list","model":%q,"usage":null,"data":[{"object":"read","index":0,"source_id":"audio-0","number":1,"kind":"audio","coordinate_space":"none","origin":"transcription","text":"Native GCS extraction evidence. Launch at dawn.","status":"complete","audio":{"duration_ms":1000,"language":"en","language_source":"detected","segments":[{"text":"Native GCS extraction evidence.","granularity":"phrase","text_start":0,"text_end":31,"start_ms":0,"end_ms":400},{"text":"Launch at dawn.","granularity":"phrase","text_start":32,"text_end":47,"start_ms":500,"end_ms":1000}]}}]}`, defaultTranscriberModel)
			return
		}
		fmt.Fprint(w, `{"text":"Native GCS extraction evidence. Launch at dawn.","language":"en","duration":1,"segments":[{"start":0,"end":0.4,"text":"Native GCS extraction evidence."},{"start":0.5,"end":1,"text":"Launch at dawn."}]}`)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestLocalNativePassageSearch(t *testing.T) {
	testLocalNativeGCSExtraction(t, nativeCorpusSmokeOptions{Search: true})
}

func checkPassageSearch(t *testing.T, client *http.Client, tableURL string) {
	cs := []explorerCollection{{ID: "pdf", Profile: "pdf", Table: "gcs_e2e", tableURL: tableURL}}
	h, err := platformHandler(cs, client, explorerCollectionsHandler(cs, client, "", nil))
	if err != nil {
		t.Fatal(err)
	}
	if w := callSurface(h, "GET", "/v1/search?mode=text&collection=all&q=flight+OR", ""); w.Code != 400 || !strings.Contains(w.Body.String(), "after OR") {
		t.Errorf("unfinished query: %d %s", w.Code, w.Body.String())
	}
	for _, tc := range []struct{ q, want string }{
		{`"Eric Trump"`, "A"},
		{"Eric Trump", "AB"},
		{"Eric OR Trump", "ABCD"},
		{`("Palm Beach" OR Manhattan) AND flight*`, "AB"},
	} {
		w := callSurface(h, "GET", "/v1/search?mode=text&collection=all&q="+url.QueryEscape(tc.q), "")
		var result struct {
			Responses []struct {
				Hits struct {
					Hits []struct {
						ID        string `json:"_id"`
						Hierarchy struct {
							Matches []struct {
								Highlights map[string][]passageFragment `json:"_highlights"`
								Source     struct{ Text string }        `json:"_source"`
								Hierarchy  struct {
									Ancestors struct {
										Unit struct {
											Provenance struct {
												Page int `json:"page_number"`
											}
										}
									}
								}
							}
						}
					}
				}
			}
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &result) != nil || len(result.Responses) != 1 {
			t.Errorf("%s: %d %.300s", tc.q, w.Code, w.Body.String())
			continue
		}
		var ids []string
		for _, hit := range result.Responses[0].Hits.Hits {
			ids = append(ids, hit.ID)
			if len(hit.Hierarchy.Matches) != 1 || hit.Hierarchy.Matches[0].Hierarchy.Ancestors.Unit.Provenance.Page != 1 {
				t.Errorf("missing page for %s: %.550s", hit.ID, w.Body.String())
				continue
			}
			match := hit.Hierarchy.Matches[0]
			fragments := match.Highlights["text"]
			if len(fragments) != 1 || !fragments[0].valid(match.Source.Text) {
				t.Errorf("missing evidence for %s in %s: %.550s", tc.q, hit.ID, w.Body.String())
				continue
			}
			f := fragments[0]
			marks := []string{}
			for _, span := range f.Spans {
				marks = append(marks, f.Text[span.Start:span.End])
			}
			if tc.q == `"Eric Trump"` && strings.Join(marks, "|") != "Eric Trump" || strings.Contains(tc.q, "flight*") && (len(marks) != 2 || !strings.HasPrefix(marks[1], "flight")) {
				t.Errorf("%s: unexpected marks %v", tc.q, marks)
			}
		}
		sort.Strings(ids)
		if strings.Join(ids, "") != tc.want {
			t.Errorf("%s got %v want %s", tc.q, ids, tc.want)
		}
	}
}
