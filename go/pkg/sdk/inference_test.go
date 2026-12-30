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

package sdk

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type inferenceRoundTripFunc func(*http.Request) (*http.Response, error)

func (f inferenceRoundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

type infiniteZeroReader struct{}

func (infiniteZeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

type closeTrackingReader struct {
	io.Reader
	closed bool
}

func (r *closeTrackingReader) Close() error {
	r.closed = true
	return nil
}

// numericDenseFrame writes embeddings as the negotiated numeric frame the
// inference server returns: magic "AFN1", uint32 kind, uint64 rows, uint64
// columns, then the values.
func numericDenseFrame(embeddings [][]float32) []byte {
	dimension := 0
	if len(embeddings) > 0 {
		dimension = len(embeddings[0])
	}
	buf := make([]byte, numericFrameHeaderBytes+len(embeddings)*dimension*4)
	copy(buf[0:4], numericFrameMagic[:])
	binary.LittleEndian.PutUint32(buf[4:8], numericFrameKindDense)
	binary.LittleEndian.PutUint64(buf[8:16], uint64(len(embeddings)))
	binary.LittleEndian.PutUint64(buf[16:24], uint64(dimension))

	offset := numericFrameHeaderBytes
	for _, vec := range embeddings {
		for _, val := range vec {
			binary.LittleEndian.PutUint32(buf[offset:offset+4], math.Float32bits(val))
			offset += 4
		}
	}
	return buf
}

func TestClient_Embed_NumericFrame(t *testing.T) {
	// The server answers with the packed frame the request asked for.
	expectedEmbeddings := [][]float32{
		{0.1, 0.2, 0.3, 0.4},
		{0.5, 0.6, 0.7, 0.8},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify request
		assert.Equal(t, "/ai/v1/embed", r.URL.Path)
		assert.Equal(t, "POST", r.Method)
		assert.Equal(t, "application/json", r.Header.Get("Content-Type"))

		// Parse request body
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)

		var req map[string]any
		err = json.Unmarshal(body, &req)
		require.NoError(t, err)
		assert.Equal(t, "test-model", req["model"])
		// Without this header the server has no reason to send a frame, so the
		// whole negotiated path would go untested.
		assert.Equal(t, numericResponseAccept, r.Header.Get("Accept"))

		w.Header().Set("Content-Type", numericResponseMediaType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(numericDenseFrame(expectedEmbeddings))
	}))
	defer server.Close()

	// Create client
	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	// Call Embed
	ctx := context.Background()
	embeddings, err := inferenceClient.Embed(ctx, "test-model", []string{"hello", "world"})
	require.NoError(t, err)

	// Verify response
	require.Len(t, embeddings, 2)
	assert.InDeltaSlice(t, expectedEmbeddings[0], embeddings[0], 0.0001)
	assert.InDeltaSlice(t, expectedEmbeddings[1], embeddings[1], 0.0001)
}

func TestClient_Embed_CurrentJSONResponse(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"model":  "test-model",
			"data": []map[string]any{
				{"object": "embedding", "index": 0, "embedding": []float32{0.1, 0.2}},
			},
			"usage": map[string]any{"prompt_tokens": 1, "total_tokens": 1},
		})
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	embeddings, err := client.Embed(context.Background(), "test-model", []string{"hello"})
	require.NoError(t, err)
	require.Len(t, embeddings, 1)
	assert.InDeltaSlice(t, []float32{0.1, 0.2}, embeddings[0], 0.0001)
}

func TestClient_EmbedRejectsUnregisteredBinaryMediaType(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-streamx")
		_, _ = w.Write(numericDenseFrame([][]float32{{0.1}}))
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	_, err = client.Embed(context.Background(), "test-model", []string{"hello"})
	require.ErrorContains(t, err, `unexpected embedding response content type "application/octet-streamx"`)
}

func TestClient_Embed_JSON(t *testing.T) {
	// Mock server that returns JSON embeddings when Accept header is set
	expectedEmbeddings := [][]float32{
		{0.1, 0.2, 0.3},
		{0.4, 0.5, 0.6},
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/embed", r.URL.Path)

		// Check if JSON was requested
		acceptHeader := r.Header.Get("Accept")
		if strings.Contains(acceptHeader, "application/json") {
			// Return JSON response
			w.Header().Set("Content-Type", "application/json")
			resp := map[string]any{
				"object": "list",
				"model":  "test-model",
				"data": []map[string]any{
					{"object": "embedding", "index": 0, "embedding": expectedEmbeddings[0]},
					{"object": "embedding", "index": 1, "embedding": expectedEmbeddings[1]},
				},
				"usage": map[string]any{"prompt_tokens": 2, "total_tokens": 2},
			}
			_ = json.NewEncoder(w).Encode(resp)
		} else {
			w.Header().Set("Content-Type", numericResponseMediaType)
			_, _ = w.Write(numericDenseFrame(expectedEmbeddings))
		}
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	resp, err := inferenceClient.EmbedJSON(ctx, "test-model", []string{"hello", "world"})
	require.NoError(t, err)

	assert.Equal(t, "test-model", resp.Model)
	embeddings, err := denseEmbeddings(resp)
	require.NoError(t, err)
	require.Len(t, embeddings, 2)
	assert.InDeltaSlice(t, expectedEmbeddings[0], embeddings[0], 0.0001)
	assert.InDeltaSlice(t, expectedEmbeddings[1], embeddings[1], 0.0001)
}

func TestClient_Embed_EmptyInput(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"model":  "test-model",
			"data":   []map[string]any{},
			"usage":  map[string]any{"prompt_tokens": 0, "total_tokens": 0},
		})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	embeddings, err := inferenceClient.Embed(ctx, "test-model", []string{})
	require.NoError(t, err)
	assert.Empty(t, embeddings)
}

func TestClient_Embed_ModelNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "model not found: unknown-model"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.Embed(ctx, "unknown-model", []string{"hello"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "model not found")
}

func TestClient_Embed_BadRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "input is required"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.Embed(ctx, "test-model", []string{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bad request")
}

func TestClient_Embed_TransientCapacityError(t *testing.T) {
	for _, reason := range []string{"inference_capacity", "inference_admission", "request_queue"} {
		t.Run(reason, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Retry-After", "1")
				w.WriteHeader(http.StatusServiceUnavailable)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error":          "MODEL_RESOURCE_BUSY",
					"message":        "insufficient inference capacity is currently available",
					"reason":         reason,
					"retryable":      true,
					"retry_after_ms": 1000,
				})
			}))
			defer server.Close()

			inferenceClient, err := NewInferenceClient(server.URL, nil)
			require.NoError(t, err)

			_, err = inferenceClient.Embed(context.Background(), "busy-model", []string{"hello"})
			require.Error(t, err)
			var capacityErr *InferenceCapacityError
			require.True(t, errors.As(err, &capacityErr))
			assert.Equal(t, "MODEL_RESOURCE_BUSY", capacityErr.Code)
			assert.Equal(t, reason, capacityErr.Reason)
			assert.Equal(t, time.Second, capacityErr.RetryAfter)
			assert.True(t, capacityErr.Temporary())
		})
	}
}

func TestClient_Embed_NonRetryableCapacityBodyIsNotTemporary(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"error":          "MODEL_RESOURCE_BUSY",
			"message":        "request cannot be retried",
			"reason":         "inference_capacity",
			"retryable":      false,
			"retry_after_ms": 1000,
		})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	_, err = inferenceClient.Embed(context.Background(), "busy-model", []string{"hello"})
	require.Error(t, err)
	var capacityErr *InferenceCapacityError
	assert.False(t, errors.As(err, &capacityErr))
	assert.Contains(t, err.Error(), "service unavailable")
}

func TestClient_Chunk(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/chunk", r.URL.Path)
		assert.Equal(t, "POST", r.Method)

		// Parse request
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)

		var req map[string]any
		err = json.Unmarshal(body, &req)
		require.NoError(t, err)
		assert.Equal(t, "This is a test document.", req["input"])

		// Return chunks
		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"chunks": []map[string]any{
				{"id": 0, "text": "This is a test", "start_char": 0, "end_char": 14},
				{"id": 1, "text": "test document.", "start_char": 10, "end_char": 24},
			},
			"model":     "fixed",
			"cache_hit": false,
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	chunks, err := inferenceClient.Chunk(ctx, "This is a test document.", ChunkConfig{
		Model:         "fixed",
		TargetTokens:  100,
		OverlapTokens: 10,
	})
	require.NoError(t, err)

	require.Len(t, chunks, 2)
	assert.Equal(t, "This is a test", chunks[0].GetText())
	assert.Equal(t, "test document.", chunks[1].GetText())
}

func TestClient_Chunk_ConfigMapping(t *testing.T) {
	// Verify that ChunkConfig fields are correctly mapped to the nested
	// inference chunk config structure (text options under "text" sub-object).
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/chunk", r.URL.Path)

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)

		var req map[string]any
		err = json.Unmarshal(body, &req)
		require.NoError(t, err)

		config, ok := req["config"].(map[string]any)
		require.True(t, ok, "config should be an object")

		// Top-level config fields
		assert.Equal(t, "fixed", config["model"])
		assert.EqualValues(t, 5, config["max_chunks"])
		assert.InDelta(t, 0.7, config["threshold"], 0.01)

		// Text-specific fields must be nested under "text"
		textConfig, ok := config["text"].(map[string]any)
		require.True(t, ok, "text config should be a nested object")
		assert.EqualValues(t, 200, textConfig["target_tokens"])
		assert.EqualValues(t, 20, textConfig["overlap_tokens"])
		assert.Equal(t, "\n\n", textConfig["separator"])

		// These fields should NOT appear at the top level
		assert.Nil(t, config["target_tokens"], "target_tokens should not be at top level")
		assert.Nil(t, config["overlap_tokens"], "overlap_tokens should not be at top level")
		assert.Nil(t, config["separator"], "separator should not be at top level")

		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"chunks":    []map[string]any{{"id": 0, "text": "chunk one", "start_char": 0, "end_char": 9}},
			"model":     "fixed",
			"cache_hit": false,
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	chunks, err := inferenceClient.Chunk(context.Background(), "Some long document text.", ChunkConfig{
		Model:         "fixed",
		TargetTokens:  200,
		OverlapTokens: 20,
		Separator:     "\n\n",
		MaxChunks:     5,
		Threshold:     0.7,
	})
	require.NoError(t, err)
	require.Len(t, chunks, 1)
}

func TestClient_ChunkMedia(t *testing.T) {
	// Verify that MediaChunkConfig fields are correctly mapped to the nested
	// inference chunk config structure (audio options under "audio" sub-object).
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/chunk", r.URL.Path)
		assert.Equal(t, "POST", r.Method)

		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)

		var req map[string]any
		err = json.Unmarshal(body, &req)
		require.NoError(t, err)

		config, ok := req["config"].(map[string]any)
		require.True(t, ok, "config should be an object")

		// Top-level config fields
		assert.Equal(t, "vad", config["model"])
		assert.EqualValues(t, 10, config["max_chunks"])
		assert.InDelta(t, 0.5, config["threshold"], 0.01)

		// Audio-specific fields must be nested under "audio"
		audioConfig, ok := config["audio"].(map[string]any)
		require.True(t, ok, "audio config should be a nested object")
		assert.EqualValues(t, 30000, audioConfig["window_duration_ms"])
		assert.EqualValues(t, 1000, audioConfig["overlap_duration_ms"])

		// These fields should NOT appear at the top level
		assert.Nil(t, config["window_duration_ms"], "window_duration_ms should not be at top level")
		assert.Nil(t, config["overlap_duration_ms"], "overlap_duration_ms should not be at top level")

		// Verify input contains media data
		input := req["input"]
		require.NotNil(t, input, "input should be present for media chunking")

		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"chunks": []map[string]any{
				{"id": 0, "text": "audio segment 1", "start_char": 0, "end_char": 15},
				{"id": 1, "text": "audio segment 2", "start_char": 15, "end_char": 30},
			},
			"model":     "vad",
			"cache_hit": false,
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	audioData := []byte("fake-audio-data")

	chunks, err := inferenceClient.ChunkMedia(context.Background(), audioData, "audio/wav", MediaChunkConfig{
		Model:             "vad",
		MaxChunks:         10,
		WindowDurationMs:  30000,
		OverlapDurationMs: 1000,
		Threshold:         0.5,
	})
	require.NoError(t, err)
	require.Len(t, chunks, 2)
	assert.Equal(t, "audio segment 1", chunks[0].GetText())
	assert.Equal(t, "audio segment 2", chunks[1].GetText())
}

func TestClient_ChunkMedia_BadRequest(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "unsupported media type"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	_, err = inferenceClient.ChunkMedia(context.Background(), []byte("data"), "video/mp4", MediaChunkConfig{
		Model: "vad",
	})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bad request")
}

func TestClient_Chunk_EmptyText(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "text is required"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.Chunk(ctx, "", ChunkConfig{})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "bad request")
}

func TestClient_ExtractClassifications(t *testing.T) {
	var gotPath string
	var gotReq struct {
		Model  string `json:"model"`
		Inputs []struct {
			Content string `json:"content"`
		} `json:"inputs"`
		Schema struct {
			Classifications []struct {
				Name   string   `json:"name"`
				Labels []string `json:"labels"`
			} `json:"classifications"`
		} `json:"schema"`
		Options struct {
			IncludeConfidence bool `json:"include_confidence"`
		} `json:"options"`
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotReq))

		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"object": "extraction",
			"model":  "intent-model",
			"data": []map[string]any{{
				"classifications": []map[string]any{{
					"name": "classification", "label": "visual", "score": 0.9,
				}},
			}},
		}
		require.NoError(t, json.NewEncoder(w).Encode(resp))
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	got, err := inferenceClient.ExtractClassifications(
		context.Background(),
		"intent-model",
		[]string{"find images"},
		[]string{"filename", "visual"},
	)
	require.NoError(t, err)

	assert.Equal(t, "/ai/v1/extract", gotPath)
	assert.Equal(t, "intent-model", gotReq.Model)
	require.Len(t, gotReq.Inputs, 1)
	assert.Equal(t, "find images", gotReq.Inputs[0].Content)
	require.Len(t, gotReq.Schema.Classifications, 1)
	assert.Equal(t, "classification", gotReq.Schema.Classifications[0].Name)
	assert.Equal(t, []string{"filename", "visual"}, gotReq.Schema.Classifications[0].Labels)
	assert.True(t, gotReq.Options.IncludeConfidence)

	require.Len(t, got, 1)
	require.Len(t, got[0].Classifications, 1)
	assert.Equal(t, Classification{Name: "classification", Label: "visual", Score: 0.9}, got[0].Classifications[0])
}

func TestClient_ExtractEntities(t *testing.T) {
	var gotPath string
	var gotReq struct {
		Model  string `json:"model"`
		Schema struct {
			Entities []string `json:"entities"`
		} `json:"schema"`
		Options struct {
			FlatNer           bool `json:"flat_ner"`
			IncludeConfidence bool `json:"include_confidence"`
			IncludeSpans      bool `json:"include_spans"`
		} `json:"options"`
	}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		require.NoError(t, json.NewDecoder(r.Body).Decode(&gotReq))

		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"object": "extraction",
			"model":  "ner-model",
			"data": []map[string]any{{
				"entities": []map[string]any{{
					"text": "Antfly", "label": "company", "score": 0.95, "start": 0, "end": 6,
				}},
			}},
		}
		require.NoError(t, json.NewEncoder(w).Encode(resp))
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	got, err := inferenceClient.ExtractEntities(
		context.Background(),
		"ner-model",
		[]string{"Antfly ships SearchAF."},
		[]string{"company"},
	)
	require.NoError(t, err)

	assert.Equal(t, "/ai/v1/extract", gotPath)
	assert.Equal(t, "ner-model", gotReq.Model)
	assert.Equal(t, []string{"company"}, gotReq.Schema.Entities)
	assert.True(t, gotReq.Options.FlatNer)
	assert.True(t, gotReq.Options.IncludeConfidence)
	assert.True(t, gotReq.Options.IncludeSpans)

	require.Len(t, got, 1)
	require.Len(t, got[0].Entities, 1)
	assert.Equal(t, ExtractedEntity{
		Text: "Antfly", Label: "company", Score: 0.95, Start: 0, End: 6,
	}, got[0].Entities[0])
}

func TestClient_Rerank(t *testing.T) {
	expectedScores := []float32{0.95, 0.72, 0.45}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/rerank", r.URL.Path)
		assert.Equal(t, "POST", r.Method)

		// Parse request
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)

		var req map[string]any
		err = json.Unmarshal(body, &req)
		require.NoError(t, err)
		assert.Equal(t, "test-reranker", req["model"])
		assert.Equal(t, "what is machine learning?", req["query"])

		assert.NotContains(t, req, "prompts")
		documents := req["documents"].([]any)
		assert.Len(t, documents, 3)
		assert.Equal(t, "Machine learning is a subset of AI...", documents[0])

		// Return scores
		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"object": "list",
			"model":  "test-reranker",
			"data": []map[string]any{
				{"object": "rerank.score", "index": 0, "score": expectedScores[0]},
				{"object": "rerank.score", "index": 1, "score": expectedScores[1]},
				{"object": "rerank.score", "index": 2, "score": expectedScores[2]},
			},
			"usage": map[string]any{"prompt_tokens": 3, "completion_tokens": 0, "total_tokens": 3},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	scores, err := inferenceClient.Rerank(ctx, "test-reranker", "what is machine learning?", []string{
		"Machine learning is a subset of AI...",
		"Deep learning uses neural networks...",
		"Data science involves statistics...",
	})
	require.NoError(t, err)

	require.Len(t, scores, 3)
	assert.InDelta(t, expectedScores[0], scores[0], 0.0001)
	assert.InDelta(t, expectedScores[1], scores[1], 0.0001)
	assert.InDelta(t, expectedScores[2], scores[2], 0.0001)
}

func TestClient_RerankMultimodal(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/rerank", r.URL.Path)
		body, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.JSONEq(t, `{
			"model": "owner/colqwen",
			"query": "invoice total",
			"documents": [[
				{"type": "text", "text": "page one"},
				{"type": "image_url", "image_url": {"url": "data:image/png;base64,AA=="}}
			]]
		}`, string(body))
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"object": "list",
			"model":  "owner/colqwen",
			"data":   []map[string]any{{"object": "rerank.score", "index": 0, "score": 0.8}},
			"usage":  map[string]any{"prompt_tokens": 1, "completion_tokens": 0, "total_tokens": 1},
		})
	}))
	defer server.Close()

	var textPart, imagePart oapi.ContentPart
	require.NoError(t, textPart.FromTextContentPart(oapi.TextContentPart{Type: oapi.TextContentPartTypeText, Text: "page one"}))
	require.NoError(t, imagePart.FromImageURLContentPart(oapi.ImageURLContentPart{
		Type:     oapi.ImageURLContentPartTypeImageUrl,
		ImageUrl: oapi.ImageURL{Url: "data:image/png;base64,AA=="},
	}))

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	scores, err := inferenceClient.RerankMultimodal(context.Background(), "owner/colqwen", "invoice total", [][]oapi.ContentPart{{textPart, imagePart}})
	require.NoError(t, err)
	require.Len(t, scores, 1)
	assert.InDelta(t, 0.8, scores[0], 0.0001)
}

func TestClient_Rerank_ModelNotFound(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "model not found: unknown-reranker"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.Rerank(ctx, "unknown-reranker", "query", []string{"doc1", "doc2"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "model not found")
}

func TestClient_Rerank_ServiceUnavailable(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "reranking not available"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.Rerank(ctx, "test-reranker", "query", []string{"doc1"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "service unavailable")
}

func TestClient_ListModels(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/models", r.URL.Path)
		assert.Equal(t, "GET", r.Method)

		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"embedders":    map[string]any{"bge-small-en-v1.5": map[string]any{}, "clip-vit-base-patch32": map[string]any{"capabilities": []string{"image"}}},
			"chunkers":     map[string]any{"fixed": map[string]any{}, "chonky": map[string]any{}},
			"rerankers":    map[string]any{"bge-reranker-v2-m3": map[string]any{}},
			"generators":   map[string]any{},
			"extractors":   map[string]any{},
			"rewriters":    map[string]any{},
			"classifiers":  map[string]any{},
			"readers":      map[string]any{},
			"transcribers": map[string]any{},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	models, err := inferenceClient.ListModels(ctx)
	require.NoError(t, err)

	assert.Len(t, models.Embedders, 2)
	assert.Contains(t, models.Embedders, "bge-small-en-v1.5")
	assert.Contains(t, models.Embedders, "clip-vit-base-patch32")
	assert.Len(t, models.Chunkers, 2)
	assert.Contains(t, models.Chunkers, "fixed")
	assert.Len(t, models.Rerankers, 1)
	assert.Contains(t, models.Rerankers, "bge-reranker-v2-m3")
}

func TestClient_CustomHTTPClient(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		resp := map[string]any{
			"embedders":    map[string]any{},
			"chunkers":     map[string]any{"fixed": map[string]any{}},
			"rerankers":    map[string]any{},
			"generators":   map[string]any{},
			"extractors":   map[string]any{},
			"rewriters":    map[string]any{},
			"classifiers":  map[string]any{},
			"readers":      map[string]any{},
			"transcribers": map[string]any{},
		}
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	// Create client with custom timeout
	customHTTPClient := &http.Client{Timeout: 5 * time.Second}
	inferenceClient, err := NewInferenceClient(server.URL, customHTTPClient)
	require.NoError(t, err)

	ctx := context.Background()
	models, err := inferenceClient.ListModels(ctx)
	require.NoError(t, err)
	assert.Len(t, models.Chunkers, 1)
	assert.Contains(t, models.Chunkers, "fixed")
}

func TestInferenceResponseLimitsApplyBeforeGeneratedParsing(t *testing.T) {
	for _, path := range []string{
		"/ai/v1",
		"/ai/v1/generate",
		"/ml/v1/predict",
		"/cloud/v1/instance/ai/v1/generate",
		"/cloud/v1/instance/ml/v1/predict",
	} {
		assert.True(t, isInferenceAPIPath(path), path)
	}

	tests := []struct {
		name   string
		status int
		limit  int64
	}{
		{name: "error", status: http.StatusInternalServerError, limit: maxErrorResponseBytes},
		{name: "json success", status: http.StatusOK, limit: maxInferenceJSONResponseBytes},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			httpClient := &http.Client{Transport: inferenceRoundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: test.status,
					Header:     http.Header{"Content-Type": {"application/json"}},
					Body:       io.NopCloser(io.LimitReader(infiniteZeroReader{}, test.limit+1)),
					Request:    req,
				}, nil
			})}
			client, err := NewInferenceClient("http://inference.test", httpClient)
			require.NoError(t, err)

			_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, nil)
			require.ErrorContains(t, err, fmt.Sprintf("inference response exceeded %d bytes", test.limit))
		})
	}

	jsonReq, err := http.NewRequest(http.MethodPost, "http://inference.test/ai/v1/embed", nil)
	require.NoError(t, err)
	binaryResp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/octet-stream"}}}
	assert.Equal(t, maxInferenceBinaryResponseBytes, inferenceResponseLimit(jsonReq, binaryResp))
	numericResp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {numericResponseMediaType}}}
	assert.Equal(t, maxInferenceNumericResponseBytes, inferenceResponseLimit(jsonReq, numericResp))
	// A media type nothing produces any more falls back to the JSON ceiling.
	sparseResp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/x-sparse-vectors"}}}
	assert.Equal(t, maxInferenceJSONResponseBytes, inferenceResponseLimit(jsonReq, sparseResp))
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream; charset=utf-8"}}}
	assert.Equal(t, maxInferenceJSONResponseBytes, inferenceResponseLimit(jsonReq, resp))
	sseReq := jsonReq.Clone(context.Background())
	sseReq.Header.Set("Accept", "application/json, text/event-stream; q=1")
	assert.Zero(t, inferenceResponseLimit(sseReq, resp))
	assert.Equal(t, "text/event-stream", inferenceMediaType(resp.Header.Get("Content-Type")))
	assert.Equal(t, "application/json", inferenceMediaType(`application/json; note="text/event-stream"`))
	assert.Empty(t, inferenceMediaType("application/json; note=text/event-stream"))
	assert.Empty(t, inferenceMediaType("not a media type"))

	for _, contentType := range []string{
		"application/octet-streamx",
		"application/json; note=text/event-stream",
		"not a media type",
		"",
	} {
		resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}}
		assert.Equal(t, maxInferenceJSONResponseBytes, inferenceResponseLimit(jsonReq, resp), contentType)
	}

	for _, path := range []string{"/db/v1/query", "/auth/v1/users", "/ai/v10/generate"} {
		originalBody := io.NopCloser(strings.NewReader("{}"))
		httpClient := &http.Client{Transport: inferenceRoundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{
				StatusCode: http.StatusOK,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       originalBody,
				Request:    req,
			}, nil
		})}
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://antfly.test"+path, nil)
		require.NoError(t, err)
		resp, err := (inferenceResponseLimitDoer{next: httpClient}).Do(req)
		require.NoError(t, err)
		_, limited := resp.Body.(*inferenceLimitedBody)
		assert.False(t, limited, path)
	}
}

func TestInferenceJSONRequestCapsSuccessfulSSEMislabeledBody(t *testing.T) {
	body := &closeTrackingReader{Reader: io.LimitReader(infiniteZeroReader{}, maxInferenceJSONResponseBytes+1)}
	httpClient := &http.Client{Transport: inferenceRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		require.NotContains(t, req.Header.Get("Accept"), "text/event-stream")
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {"text/event-stream"}},
			Body:       body,
			Request:    req,
		}, nil
	})}
	client, err := NewInferenceClient("http://inference.test", httpClient)
	require.NoError(t, err)

	_, err = client.Embed(context.Background(), "target", []string{"hello"})
	require.ErrorContains(t, err, fmt.Sprintf("inference response exceeded %d bytes", maxInferenceJSONResponseBytes))
	assert.True(t, body.closed, "generated response parser must close the rejected body")
}

func TestInferenceNumericResponseLimitRejectsOversizedBody(t *testing.T) {
	httpClient := &http.Client{Transport: inferenceRoundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": {numericResponseMediaType}},
			Body:       io.NopCloser(io.LimitReader(infiniteZeroReader{}, maxInferenceNumericResponseBytes+1)),
			Request:    req,
		}, nil
	})}
	client, err := NewInferenceClient("http://inference.test", httpClient)
	require.NoError(t, err)

	_, err = client.Embed(context.Background(), "target", []string{"hello"})
	require.ErrorContains(t, err, fmt.Sprintf("inference response exceeded %d bytes", maxInferenceNumericResponseBytes))
}

func TestDecodeNumericDenseFrameRejectsForgedHeaders(t *testing.T) {
	frame := func(mutate func([]byte)) []byte {
		body := numericDenseFrame([][]float32{{0.25, 0.5}})
		mutate(body)
		return body
	}
	for _, test := range []struct {
		name string
		body []byte
	}{
		{name: "short header", body: make([]byte, numericFrameHeaderBytes-1)},
		{name: "wrong magic", body: frame(func(b []byte) { b[3] = '2' })},
		{name: "wrong kind", body: frame(func(b []byte) { binary.LittleEndian.PutUint32(b[4:8], 2) })},
		{name: "zero dimension", body: frame(func(b []byte) { binary.LittleEndian.PutUint64(b[16:24], 0) })},
		{name: "multiplication overflow", body: frame(func(b []byte) {
			binary.LittleEndian.PutUint64(b[8:16], ^uint64(0))
			binary.LittleEndian.PutUint64(b[16:24], 2)
		})},
		{name: "declared payload mismatch", body: frame(func(b []byte) { binary.LittleEndian.PutUint64(b[8:16], 2) })},
		{name: "trailing data", body: append(numericDenseFrame([][]float32{{0.25}}), 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := decodeNumericDenseFrame(test.body)
			require.Error(t, err)
		})
	}

	embeddings, err := decodeNumericDenseFrame(numericDenseFrame([][]float32{{0.25, 0.5}, {-1, 0}}))
	require.NoError(t, err)
	require.Len(t, embeddings, 2)
	assert.InDeltaSlice(t, []float32{0.25, 0.5}, embeddings[0], 0.0001)
	assert.InDeltaSlice(t, []float32{-1, 0}, embeddings[1], 0.0001)
}

func TestClient_ContextCancellation(t *testing.T) {
	started := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := inferenceClient.Embed(ctx, "test-model", []string{"hello"})
		result <- err
	}()
	// Cancel an in-flight request, rather than relying on a timed server sleep.
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("inference request did not reach the server")
	}
	cancel()
	select {
	case err := <-result:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		t.Fatal("inference request ignored cancellation")
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("server did not observe request cancellation")
	}
}

func TestClient_ServerErr(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(map[string]string{"error": "internal server error"})
	}))
	defer server.Close()

	inferenceClient, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.Embed(ctx, "test-model", []string{"hello"})
	require.Error(t, err)
	assert.Contains(t, err.Error(), "server error")
}

func TestClient_URLNormalization(t *testing.T) {
	// Test that trailing slash is handled correctly
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Verify no double slashes
		assert.NotContains(t, r.URL.Path, "//")
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"embedders":    map[string]any{},
			"chunkers":     map[string]any{},
			"rerankers":    map[string]any{},
			"generators":   map[string]any{},
			"extractors":   map[string]any{},
			"rewriters":    map[string]any{},
			"classifiers":  map[string]any{},
			"readers":      map[string]any{},
			"transcribers": map[string]any{},
		})
	}))
	defer server.Close()

	// Test with trailing slash
	inferenceClient, err := NewInferenceClient(server.URL+"/", nil)
	require.NoError(t, err)

	ctx := context.Background()
	_, err = inferenceClient.ListModels(ctx)
	require.NoError(t, err)
}

func TestClient_Generate_Speculation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/generate", r.URL.Path)
		var req map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		assert.Equal(t, "draft", req["draft_model"])
		assert.Equal(t, float64(3), req["speculative_k"])
		assert.Equal(t, "auto", req["speculation_policy"])
		assert.Equal(t, "probe", req["speculation_calibration"])

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id": "chatcmpl-test", "object": "chat.completion", "created": 1, "model": "target",
			"choices": []map[string]any{{
				"index": 0, "finish_reason": "stop",
				"message": map[string]any{"role": "assistant", "content": "ok"},
			}},
			"usage":       map[string]any{"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
			"speculation": map[string]any{"policy": "auto", "calibration": "probe", "decision": "active"},
		})
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	resp, err := client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, &GenerateConfig{
		DraftModel:             "draft",
		SpeculativeK:           3,
		SpeculationPolicy:      oapi.InferenceGenerateRequestSpeculationPolicyAuto,
		SpeculationCalibration: oapi.InferenceGenerateRequestSpeculationCalibrationProbe,
	})
	require.NoError(t, err)
	require.NotNil(t, resp.Speculation)
	assert.Equal(t, "active", resp.Speculation.Decision)

	var withoutSpeculation oapi.InferenceGenerateResponse
	require.NoError(t, json.Unmarshal([]byte(`{"speculation":null}`), &withoutSpeculation))
	assert.Nil(t, withoutSpeculation.Speculation)
}

func TestClient_PrepareChatContext_ForwardsPolicyAndParsesDiagnostics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/generate/context/prepare", r.URL.Path)
		var body map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
		assert.Equal(t, "inspect", body["mode"])
		assert.Equal(t, "none", body["tool_choice"])
		assert.Equal(t, map[string]any{"enable_thinking": false}, body["chat_template_kwargs"])
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"messages":[],"context":{"policy":"inspect","applied":false,"original_input_tokens":0,"effective_input_tokens":0,"target_input_tokens":128,"reserved_output_tokens":16,"dropped_messages":0,"retained_messages":0,"retained_from_message":0,"checkpoint_applied":false,"windowed":false,"compacted":false},"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`)
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	toolChoice := oapi.InferenceToolChoice{}
	require.NoError(t, toolChoice.FromInferenceToolChoice0(oapi.InferenceToolChoice0None))
	enableThinking := false
	response, err := client.PrepareChatContext(context.Background(), oapi.InferenceContextPrepareRequest{
		Model:              "gemma",
		Mode:               oapi.InferenceContextPrepareRequestModeInspect,
		ToolChoice:         toolChoice,
		ChatTemplateKwargs: oapi.InferenceGenerateChatTemplateKwargs{EnableThinking: &enableThinking},
	})
	require.NoError(t, err)
	assert.Equal(t, 128, response.Context.TargetInputTokens)
}

func TestClient_Generate_FailsClosedWithoutManagedPolicyAttestation(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"legacy","object":"chat.completion","created":1,"model":"gemma","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":0,"total_tokens":1}}`)
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	_, err = client.Generate(context.Background(), "gemma", []oapi.InferenceChatMessage{NewUserMessage("hello")}, &GenerateConfig{
		ContextManagement: &oapi.InferenceContextManagement{Mode: oapi.InferenceContextManagementModeReject},
	})
	require.ErrorContains(t, err, "did not attest the requested context policy")
}

func TestInferenceRequests_PreserveDeveloperInstructions(t *testing.T) {
	messages := []oapi.InferenceChatMessage{NewChatMessage(oapi.InferenceRoleDeveloper, "Preserve these instructions."), NewUserMessage("hello")}
	for _, request := range []any{
		oapi.InferenceGenerateRequest{Model: "gemma", Messages: messages},
		oapi.InferenceContextPrepareRequest{Model: "gemma", Messages: messages},
	} {
		encoded, err := json.Marshal(request)
		require.NoError(t, err)
		var decoded struct {
			Messages []oapi.InferenceChatMessage `json:"messages"`
		}
		require.NoError(t, json.Unmarshal(encoded, &decoded))
		require.Equal(t, oapi.InferenceRoleDeveloper, decoded.Messages[0].Role)
	}
}

func TestGenerateWithMemoryModule(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "/ai/v1/generate", r.URL.Path)
		var req oapi.InferenceGenerateRequest
		if !assert.NoError(t, json.NewDecoder(r.Body).Decode(&req)) || !assert.NotNil(t, req.MemoryModule) {
			return
		}
		assert.Equal(t, "lab/g", req.Model)
		assert.Equal(t, "lab/m", req.MemoryModule.Model)
		assert.Equal(t, "lab/e", req.MemoryModule.Embedder)
		assert.Equal(t, []oapi.InferenceMemoryModulePassage{{Id: "p1", Text: "Jo holds the key."}}, req.MemoryModule.Passages)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"id","object":"chat.completion","model":"lab/g","created":0,"choices":[{"message":{"role":"assistant","content":"Jo"},"index":0,"finish_reason":"stop"}],"usage":{"completion_tokens":1,"prompt_tokens":7,"total_tokens":8},"citations":[{"passage_id":"p1","start_byte":0,"end_byte":2,"text":"Jo"}],"memory_diagnostics":{"model":"lab/m","embedder":"lab/e","abstained":false,"context_source":"supplied_documents"}}`)
	}))
	defer server.Close()
	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	defer client.Close()
	result, err := client.Generate(context.Background(), "lab/g", []oapi.InferenceChatMessage{NewUserMessage("Who holds the key?")}, &GenerateConfig{
		MemoryModule: &oapi.InferenceMemoryModuleOptions{Model: "lab/m", Embedder: "lab/e", Passages: []oapi.InferenceMemoryModulePassage{{Id: "p1", Text: "Jo holds the key."}}},
	})
	require.NoError(t, err)
	require.Len(t, result.Citations, 1)
	assert.Equal(t, "p1", result.Citations[0].PassageId)
	require.NotNil(t, result.MemoryDiagnostics)
	assert.Equal(t, "lab/m", result.MemoryDiagnostics.Model)
}

func TestInferenceGenerateRequest_OmitsSamplingAndSpeculationDefaults(t *testing.T) {
	encoded, err := json.Marshal(oapi.InferenceGenerateRequest{
		Model:    "target",
		Messages: []oapi.InferenceChatMessage{NewUserMessage("hello")},
	})
	require.NoError(t, err)

	var request map[string]any
	require.NoError(t, json.Unmarshal(encoded, &request))
	for _, field := range []string{"temperature", "top_p", "top_k", "speculative_k"} {
		assert.NotContains(t, request, field)
	}
}

func TestClient_Generate_PreservesExplicitThinkingFalse(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		requests = append(requests, request)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-test","object":"chat.completion","created":1,"model":"target","choices":[],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`)
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, nil)
	require.NoError(t, err)
	enableThinking := false
	_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, &GenerateConfig{
		EnableThinking: &enableThinking,
	})
	require.NoError(t, err)

	require.Len(t, requests, 2)
	assert.NotContains(t, requests[0], "chat_template_kwargs")
	assert.Equal(t, map[string]any{"enable_thinking": false}, requests[1]["chat_template_kwargs"])
}

func TestClient_Generate_ExplicitSamplingZeroOverrides(t *testing.T) {
	var requests []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		requests = append(requests, request)

		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"chatcmpl-test","object":"chat.completion","created":1,"model":"target","choices":[],"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}}`)
	}))
	defer server.Close()

	zeroFloat := float32(0)
	zeroInt := 0
	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, &GenerateConfig{
		Temperature: 0.7,
		TopP:        0.9,
		TopK:        50,
	})
	require.NoError(t, err)
	_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, &GenerateConfig{
		Temperature:         0.7,
		TemperatureOverride: &zeroFloat,
		TopP:                0.9,
		TopPOverride:        &zeroFloat,
		TopK:                50,
		TopKOverride:        &zeroInt,
	})
	require.NoError(t, err)
	require.Len(t, requests, 2)
	assert.InDelta(t, 0.7, requests[0]["temperature"], 0.0001)
	assert.InDelta(t, 0.9, requests[0]["top_p"], 0.0001)
	assert.Equal(t, float64(50), requests[0]["top_k"])
	assert.Equal(t, float64(0), requests[1]["temperature"])
	assert.Equal(t, float64(0), requests[1]["top_p"])
	assert.Equal(t, float64(0), requests[1]["top_k"])
}

func TestClient_Generate_PreservesErrorCodeAndMessage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":"INVALID_REQUEST","message":"temperature must be between 0 and 2","retryable":false}`)
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, nil)
	require.EqualError(t, err, "bad request: temperature must be between 0 and 2 (INVALID_REQUEST)")
}

func TestInferenceErrorDetail(t *testing.T) {
	tests := []struct {
		name string
		err  oapi.InferenceError
		want string
	}{
		{name: "code only", err: oapi.InferenceError{Error: "INVALID_REQUEST"}, want: "INVALID_REQUEST"},
		{name: "message only", err: oapi.InferenceError{Message: "invalid request"}, want: "invalid request"},
		{name: "same code and message", err: oapi.InferenceError{Error: "invalid request", Message: "invalid request"}, want: "invalid request"},
		{name: "code and detail", err: oapi.InferenceError{Error: "INVALID_REQUEST", Message: "invalid request"}, want: "invalid request (INVALID_REQUEST)"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, inferenceErrorDetail(&tt.err))
		})
	}
}

func TestClient_Generate_MemoryBudgetExceeded(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInsufficientStorage)
		_, _ = io.WriteString(w, `{"error":"MEMORY_BUDGET_EXCEEDED","message":"model needs 8 GiB","retryable":true}`)
	}))
	defer server.Close()

	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, nil)
	require.EqualError(t, err, "memory budget exceeded: model needs 8 GiB (MEMORY_BUDGET_EXCEEDED)")
	var apiErr *InferenceAPIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, http.StatusInsufficientStorage, apiErr.StatusCode)
	assert.Equal(t, "MEMORY_BUDGET_EXCEEDED", apiErr.Code)
	assert.Equal(t, "model needs 8 GiB (MEMORY_BUDGET_EXCEEDED)", apiErr.Message)
	require.NotNil(t, apiErr.Retryable)
	assert.True(t, *apiErr.Retryable)
}

func TestInferenceResponseErrorPreservesUnknownRetryability(t *testing.T) {
	err := inferenceResponseError(http.StatusServiceUnavailable, []byte(`{"error":"not_ready"}`))
	var apiErr *InferenceAPIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, "not_ready", apiErr.Code)
	assert.Nil(t, apiErr.Retryable)
}

func TestClient_Generate_PreservesUnifiedAuthAndRemoteContentErrors(t *testing.T) {
	tests := []struct {
		status int
		code   string
	}{
		{status: http.StatusUnauthorized, code: "UNAUTHORIZED"},
		{status: http.StatusBadRequest, code: "INVALID_CONTENT_URL"},
		{status: http.StatusForbidden, code: "CONTENT_NOT_ALLOWED"},
		{status: http.StatusRequestEntityTooLarge, code: "CONTENT_TOO_LARGE"},
		{status: http.StatusBadGateway, code: "CONTENT_FETCH_FAILED"},
		{status: http.StatusServiceUnavailable, code: "not_ready"},
	}

	for _, test := range tests {
		t.Run(test.code, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(test.status)
				_, _ = fmt.Fprintf(w, `{"error":%q,"message":"request rejected","retryable":false}`, test.code)
			}))
			defer server.Close()

			client, err := NewInferenceClient(server.URL, nil)
			require.NoError(t, err)
			_, err = client.Generate(context.Background(), "target", []oapi.InferenceChatMessage{NewUserMessage("hello")}, nil)
			var apiErr *InferenceAPIError
			require.ErrorAs(t, err, &apiErr)
			assert.Equal(t, test.status, apiErr.StatusCode)
			assert.Equal(t, test.code, apiErr.Code)
			require.NotNil(t, apiErr.Retryable)
			assert.False(t, *apiErr.Retryable)
		})
	}
}

func TestGenerateResponsePreservesUnknownAndMeasuredUsage(t *testing.T) {
	for _, usage := range []string{"null", `{"prompt_tokens":2,"completion_tokens":1,"total_tokens":5}`} {
		t.Run(usage, func(t *testing.T) {
			body := `{"id":"generation","object":"chat.completion","created":1,"model":"google","choices":[],"usage":` + usage + `}`
			var response oapi.InferenceGenerateResponse
			require.NoError(t, json.Unmarshal([]byte(body), &response))
			if usage == "null" {
				require.Nil(t, response.Usage)
			} else {
				require.NotNil(t, response.Usage)
				require.Equal(t, 5, response.Usage.TotalTokens)
			}
		})
	}
}

func TestGeneratedInferenceRequestsPreserveNestedConfiguration(t *testing.T) {
	for _, extraction := range []bool{false, true} {
		t.Run(fmt.Sprint(extraction), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body map[string]any
				require.NoError(t, json.NewDecoder(r.Body).Decode(&body))
				assert.NotContains(t, body, "model")
				assert.Equal(t, "registered", body["generator"].(map[string]any)["model"])
				assert.Equal(t, "verdict_only", body["probabilities"])
				w.Header().Set("Content-Type", "application/json")
				if extraction {
					assert.Equal(t, "/ai/v1/extract", r.URL.Path)
					assert.Equal(t, "generated", body["method"])
					_, _ = io.WriteString(w, `{"object":"extraction","model":"registered","data":[]}`)
				} else {
					assert.Equal(t, "/ai/v1/decisions", r.URL.Path)
					assert.Equal(t, "generated", body["decision_method"])
					_, _ = io.WriteString(w, `{"model":"registered","answers":[],"usage":{"input_tokens":0,"output_tokens":0}}`)
				}
			}))
			defer server.Close()
			client, err := NewInferenceClient(server.URL, nil)
			require.NoError(t, err)
			if extraction {
				var request oapi.GeneratedExtractionRequest
				require.NoError(t, json.Unmarshal([]byte(`{"method":"generated","generator":{"provider":"antfly","model":"registered"},"probabilities":"verdict_only","inputs":[{"content":"source"}],"schema":{"entities":["person"]}}`), &request))
				_, err = client.ExtractGenerated(context.Background(), request)
			} else {
				var request oapi.GeneratedDecideRequest
				require.NoError(t, json.Unmarshal([]byte(`{"decision_method":"generated","generator":{"provider":"antfly","model":"registered"},"probabilities":"verdict_only","input":"source","questions":[{"name":"answer","type":"predicate","instructions":"Is it present?"}]}`), &request))
				_, err = client.DecideGenerated(context.Background(), request)
			}
			require.NoError(t, err)
		})
	}
}

func TestInferenceDecidePreservesTextAndMultimodalEvidence(t *testing.T) {
	for _, input := range []string{
		`"Inspect this item"`,
		`[{"role":"user","content":[{"type":"input_text","text":"Inspect"},{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgo=","detail":"auto"}]}]`,
	} {
		t.Run(input, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/ai/v1/decisions", r.URL.Path)
				var request struct {
					Input json.RawMessage `json:"input"`
				}
				require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
				assert.JSONEq(t, input, string(request.Input))
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"model":"vision","answers":[],"usage":{"input_tokens":2,"output_tokens":0}}`)
			}))
			defer server.Close()
			client, err := NewInferenceClient(server.URL, nil)
			require.NoError(t, err)
			var evidence oapi.DecisionEvidence
			require.NoError(t, json.Unmarshal([]byte(input), &evidence))
			_, err = client.Decide(context.Background(), oapi.InferenceDecideRequest{Model: "deciders/visual", Input: evidence})
			require.NoError(t, err)
		})
	}
}

func TestInferenceDecidePreservesMultimodalBatchAndItemErrors(t *testing.T) {
	const body = `{"model":"deciders/visual","context_version":1,"contexts":["Inspect the return"],"inputs":[{"id":"text","input":"Damaged parcel","context_index":0},{"id":"photo","input":[{"role":"user","content":[{"type":"input_image","image_url":"https://example.org/a.png"}]}],"context_index":0}],"questions":[{"name":"damaged","type":"predicate","instructions":"Damaged?"}]}`
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		actual, err := io.ReadAll(r.Body)
		require.NoError(t, err)
		assert.JSONEq(t, body, string(actual))
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"model":"vision","data":[{"input_index":0,"id":"text","model":"resolved","answers":[]},{"input_index":1,"id":"photo","answers":[],"error":"DecisionRefused"}],"usage":{"input_tokens":12,"output_tokens":1}}`)
	}))
	defer server.Close()
	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	var request oapi.InferenceDecideRequest
	require.NoError(t, json.Unmarshal([]byte(body), &request))
	response, err := client.Decide(context.Background(), request)
	require.NoError(t, err)
	require.Len(t, response.Data, 2)
	assert.Equal(t, "photo", response.Data[1].Id)
	assert.Equal(t, "DecisionRefused", response.Data[1].Error)
	assert.Equal(t, "resolved", response.Data[0].Model)
	assert.Equal(t, 12, response.Usage.InputTokens)
}

func TestGeneratedDecisionsPreserveMultimodalEvidence(t *testing.T) {
	const evidence = `[{"role":"user","content":[{"type":"input_text","text":"Inspect"},{"type":"input_image","image_url":"data:image/png;base64,iVBORw0KGgo="}]}]`
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprint(batch), func(t *testing.T) {
			payload := `"input":` + evidence
			if batch {
				payload = `"inputs":[{"id":"text","input":"source"},{"id":"image","input":` + evidence + `}]`
			}
			wire := `{"decision_method":"generated","generator":{"provider":"antfly","model":"vision"},"probabilities":"verdict_only",` + payload + `,"questions":[{"name":"answer","type":"predicate","instructions":"Present?"}]}`
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				require.NoError(t, err)
				assert.JSONEq(t, wire, string(body))
				w.Header().Set("Content-Type", "application/json")
				_, _ = io.WriteString(w, `{"model":"vision","answers":[],"usage":{"input_tokens":2,"output_tokens":0}}`)
			}))
			defer server.Close()
			client, err := NewInferenceClient(server.URL, nil)
			require.NoError(t, err)
			var request oapi.GeneratedDecideRequest
			require.NoError(t, json.Unmarshal([]byte(wire), &request))
			_, err = client.DecideGenerated(context.Background(), request)
			require.NoError(t, err)
		})
	}
}

func TestContextToolResultOutcomesDistinguishFirstMessageFromArchivedEvidence(t *testing.T) {
	// Reused IDs need provenance: index zero is a real input message, while
	// omitted index means evidence from the earlier checkpoint.
	wire := `{"tool_results":[{"tool_call_id":"reused","disposition":"retained","message_index":0},{"tool_call_id":"reused","disposition":"summarized"}]}`
	var diagnostics oapi.InferenceContextDiagnostics
	require.NoError(t, json.Unmarshal([]byte(wire), &diagnostics))
	require.Len(t, diagnostics.ToolResults, 2)
	require.NotNil(t, diagnostics.ToolResults[0].MessageIndex)
	assert.Equal(t, 0, *diagnostics.ToolResults[0].MessageIndex)
	assert.Nil(t, diagnostics.ToolResults[1].MessageIndex)
	encoded, err := json.Marshal(diagnostics.ToolResults)
	require.NoError(t, err)
	assert.JSONEq(t, `[{"tool_call_id":"reused","disposition":"retained","message_index":0},{"tool_call_id":"reused","disposition":"summarized"}]`, string(encoded))
}

func TestAnthropicGeneratorPreservesWorkspaceAndImageBudget(t *testing.T) {
	original := `{"provider":"anthropic","model":"future-claude","workspace_id":"workspace","max_image_input_tokens":8192}`
	var config oapi.GeneratorConfig
	require.NoError(t, json.Unmarshal([]byte(original), &config))
	encoded, err := json.Marshal(config)
	require.NoError(t, err)
	require.JSONEq(t, original, string(encoded))
}

func TestGenerationStreamPreservesNativeThinkingMetadata(t *testing.T) {
	original := `{"extra_content":{"anthropic":{"event":{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"native-signature"}}}}}`
	var delta oapi.InferenceGenerateDelta
	require.NoError(t, json.Unmarshal([]byte(original), &delta))
	encoded, err := json.Marshal(delta)
	require.NoError(t, err)
	require.JSONEq(t, original, string(encoded))
}

func TestClient_ReadAudioPreservesRecognitionOptionsAndTemporalEvidence(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		require.Equal(t, "/ai/v1/read", r.URL.Path)
		var request map[string]any
		require.NoError(t, json.NewDecoder(r.Body).Decode(&request))
		require.Equal(t, "transcribers/meeting", request["model"])
		require.Equal(t, "c291cmNl", request["audio"])
		// An empty diarization object is sent: its presence enables defaults.
		require.Equal(t, map[string]any{"language": "en", "timestamps": true, "diarization": map[string]any{}}, request["audio_options"])
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"object":"list","model":"transcribers/meeting","usage":{"prompt_tokens":0,"completion_tokens":1,"total_tokens":1},"data":[{"object":"read","index":0,"source_id":"audio-0","kind":"audio","origin":"transcription","status":"truncated","text":"hello","audio":{"language":"en","language_source":"forced","duration_ms":90000,"segments":[{"text":"hello","text_start":0,"text_end":5,"start_ms":65000,"end_ms":66000}]}}]}`)
	}))
	defer server.Close()
	client, err := NewInferenceClient(server.URL, nil)
	require.NoError(t, err)
	on := true
	result, err := client.ReadAudio(context.Background(), "transcribers/meeting", []byte("source"), oapi.InferenceAudioReadOptions{Language: "en", Timestamps: &on, Diarization: &oapi.AudioDiarizationOptions{}})
	require.NoError(t, err)
	require.Len(t, result.Data, 1)
	assert.Equal(t, int64(65000), result.Data[0].Audio.Segments[0].StartMs)
	assert.Equal(t, int64(5), result.Data[0].Audio.Segments[0].TextEnd)
	assert.EqualValues(t, "truncated", result.Data[0].Status)
}

func TestAudioReadUnknownDurationRoundTrip(t *testing.T) {
	for _, duration := range []string{"null", "0", "90000"} {
		t.Run(duration, func(t *testing.T) {
			var metadata oapi.InferenceAudioReadMetadata
			require.NoError(t, json.Unmarshal([]byte(`{"duration_ms":`+duration+`}`), &metadata))
			if duration == "null" {
				require.Nil(t, metadata.DurationMs)
			} else {
				require.NotNil(t, metadata.DurationMs)
			}
			encoded, err := json.Marshal(metadata)
			require.NoError(t, err)
			assert.JSONEq(t, `{"duration_ms":`+duration+`}`, string(encoded))
		})
	}
}

func TestAudioReadMetadataPresenceRoundTrip(t *testing.T) {
	for _, audio := range []string{"null", `{"duration_ms":null}`, `{"duration_ms":0}`} {
		t.Run(audio, func(t *testing.T) {
			var item oapi.InferenceReadResult
			require.NoError(t, json.Unmarshal([]byte(`{"audio":`+audio+`}`), &item))
			if audio == "null" {
				require.Nil(t, item.Audio)
				return
			}
			require.NotNil(t, item.Audio)
			encoded, err := json.Marshal(item)
			require.NoError(t, err)
			var fields map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(encoded, &fields))
			assert.JSONEq(t, audio, string(fields["audio"]))
		})
	}
}

func TestCascadeAgreementTraceRoundTripPreservesFalseAndAbsence(t *testing.T) {
	for _, wire := range []string{
		`{"decider":"c","definition_sha256":"abc","answered_by":"strong","stages":[],"agreement_status":"agreed","agreed":true}`,
		`{"decider":"c","definition_sha256":"abc","answered_by":"strong","stages":[],"agreement_status":"disagreed","agreed":false,"disagreed_questions":["same"]}`,
		`{"decider":"c","definition_sha256":"abc","answered_by":"fast","stages":[],"agreement_status":"unverified"}`,
	} {
		var trace oapi.DecisionCascadeTrace
		require.NoError(t, json.Unmarshal([]byte(wire), &trace))
		encoded, err := json.Marshal(trace)
		require.NoError(t, err)
		assert.JSONEq(t, wire, string(encoded))
	}
}
