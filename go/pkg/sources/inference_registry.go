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

package sources

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/antflydb/antfly/go/pkg/sources/management"
)

var modelName = regexp.MustCompile("^[A-Za-z0-9_-][A-Za-z0-9_.-]{0,127}$")
var modelID = regexp.MustCompile("^[A-Za-z0-9_@-][A-Za-z0-9_.@:/-]{0,254}$")

func EmptyInference() management.InferenceSettings {
	return management.InferenceSettings{Generators: map[string]management.SourceModel{}, Deciders: map[string]management.SourceModel{}}
}

// ChangeInference is applied to a locked snapshot. Secret writes are a separate
// operation and their values never enter the settings document.
func ChangeInference(v management.InferenceSettings, c management.InferenceChange) (management.InferenceSettings, error) {
	bad := func() (management.InferenceSettings, error) {
		return management.InferenceSettings{}, management.Failure(400, "invalid_inference_change")
	}
	if c.Value != "" || v.Generators == nil || v.Deciders == nil {
		return bad()
	}
	v.Generators = maps.Clone(v.Generators)
	v.Deciders = maps.Clone(v.Deciders)
	if c.Action == "configure" {
		if c.Name != "" || c.Provider != "" || c.ApiKeyRef != "" || c.Model != "" {
			return bad()
		}
		if c.Decider != "" {
			v.Decider = c.Decider
		}
		if c.Generator != "" {
			v.Generator = c.Generator
		}
		if v.Decider == "-" {
			v.Decider = ""
		}
		if v.Generator == "-" {
			v.Generator = ""
		}
		if c.Threshold != nil {
			if !(*c.Threshold >= 0 && *c.Threshold <= 1) {
				return bad()
			}
			v.Threshold = c.Threshold
		}
		if c.AllowLiveInference != nil {
			v.AllowLiveInference = c.AllowLiveInference
		}
	} else {
		if c.Name == "-" || !modelName.MatchString(c.Name) || c.Decider != "" || c.Generator != "" || c.Threshold != nil || c.AllowLiveInference != nil {
			return bad()
		}
		var group map[string]management.SourceModel
		switch c.Action {
		case "create_generator", "set_generator", "delete_generator":
			group = v.Generators
		case "create_decider", "set_decider", "delete_decider":
			group = v.Deciders
		default:
			return bad()
		}
		if _, exists := group[c.Name]; exists && strings.HasPrefix(c.Action, "create_") {
			return management.InferenceSettings{}, management.Failure(409, "model_already_exists")
		}
		if strings.HasPrefix(c.Action, "delete_") {
			if c.Model != "" || c.Provider != "" || c.ApiKeyRef != "" {
				return bad()
			}
			delete(group, c.Name)
		} else {
			if !modelID.MatchString(c.Model) || strings.Contains(c.Model, "//") || strings.Contains(c.Model, "..") || strings.HasPrefix(c.Model, "connections/") {
				return bad()
			}
			switch c.Provider {
			case "antfly":
				if c.ApiKeyRef != "" {
					return bad()
				}
			case "openai", "anthropic", "openrouter", "trustedrouter", "gemini":
				if strings.HasSuffix(c.Action, "_decider") || c.ApiKeyRef != c.Provider+".api_key" {
					return bad()
				}
			default:
				return bad()
			}
			group[c.Name] = management.SourceModel{Provider: c.Provider, Model: c.Model, ApiKeyRef: c.ApiKeyRef}
		}
	}
	if len(v.Deciders)+len(v.Generators) > 128 {
		return bad()
	}
	if _, ok := v.Deciders[v.Decider]; !ok && v.Decider != "" {
		return bad()
	}
	if _, ok := v.Generators[v.Generator]; !ok && v.Generator != "" {
		return bad()
	}
	return v, nil
}

func ValidInferenceSecret(c management.InferenceChange) bool {
	switch c.Name {
	case "openai.api_key", "anthropic.api_key", "openrouter.api_key", "trustedrouter.api_key", "gemini.api_key":
	default:
		return false
	}
	return c.Provider == "" && c.Model == "" && c.ApiKeyRef == "" && c.Decider == "" && c.Generator == "" && c.Threshold == nil && c.AllowLiveInference == nil && c.Action == "set_secret" && len(c.Value) > 0 && len(c.Value) <= 16384 && !strings.ContainsAny(c.Value, "\r\n\x00") && strings.TrimSpace(c.Value) == c.Value
}

// NativeInference resolves named source models. The decider is addressed
// directly on the decisions route. The agent can bind a generator to a
// host-managed inference connection without handling any secret values.
func NativeInference(v management.InferenceSettings, r management.RankedRequest, connection func(string) string) (*SourceInference, error) {
	name, gen := v.Decider, v.Generator
	if r.Decider != "" {
		name = r.Decider
	}
	if r.Generator != "" {
		gen = r.Generator
	}
	d, ok := v.Deciders[name]
	if name != "" && !ok {
		return nil, management.Failure(400, "unknown_decider")
	}
	g, ok := v.Generators[gen]
	if gen != "" && !ok {
		return nil, management.Failure(400, "unknown_generator")
	}
	raw, _ := json.Marshal(v)
	model := &SourceInference{revision: sha256.Sum256(raw), AllowLive: v.AllowLiveInference != nil && *v.AllowLiveInference && os.Getenv("ANTFLY_SOURCE_LIVE_INFERENCE") == "true"}
	if v.Threshold != nil {
		model.Threshold = v.Threshold
	}
	qualify := func(m management.SourceModel) string {
		if connection == nil {
			return m.Model
		}
		return "connections/" + connection(m.Provider) + "/models/" + m.Model
	}
	if name != "" {
		model.DecisionModel = d.Model
	}
	if gen != "" {
		cfg := map[string]string{"model": qualify(g), "provider": g.Provider}
		if connection == nil && g.ApiKeyRef != "" {
			cfg["api_key"] = "${secret:" + g.ApiKeyRef + "}"
		}
		model.Generator, _ = json.Marshal(cfg)
	}
	return model, nil
}

func (b localManagement) publisherForInference() (Publisher, error) {
	s := b.s
	s.mu.Lock()
	defer s.mu.Unlock()
	p := Publisher{Endpoint: s.profile.Endpoint, Token: os.Getenv(s.profile.DataPlaneTokenEnv)}
	if s.closed || s.profile.DataPlaneTokenEnv != "" && p.Token == "" {
		return Publisher{}, management.Failure(503, "data_plane_unavailable")
	}
	return p, nil
}

// Serialize settings changes in the service owning the state directory.
// Caller holds the service mutex. No network I/O while holding it.
func (b localManagement) settingsLocked(c *management.InferenceChange) (management.InferenceSettings, bool, error) {
	v := EmptyInference()
	if b.s.closed {
		return v, false, management.Failure(503, "source_service_closed")
	}
	path := filepath.Join(b.s.directory, "inference.json")
	err := loadJSON(path, &v, 256<<10)
	exists := err == nil
	if !exists && !errors.Is(err, os.ErrNotExist) {
		return v, false, err
	}
	if c == nil {
		return v, exists, nil
	}
	next, err := ChangeInference(v, *c)
	if err != nil {
		return v, exists, err
	}
	return next, true, writeJSON(path, next, 256<<10)
}

func (b localManagement) ManageInference(ctx context.Context, c *management.InferenceChange) (management.InferenceSettings, error) {
	if c != nil && c.Action == "set_secret" {
		if !ValidInferenceSecret(*c) {
			return management.InferenceSettings{}, management.Failure(400, "invalid_secret")
		}
		p, err := b.publisherForInference()
		if err != nil {
			return management.InferenceSettings{}, err
		}
		if _, err = p.call(ctx, "PUT", "/secrets/"+c.Name, map[string]string{"value": c.Value}); err != nil {
			return management.InferenceSettings{}, management.Failure(503, "secret_write_failed")
		}
		c = nil
	}
	b.s.mu.Lock()
	defer b.s.mu.Unlock()
	v, _, err := b.settingsLocked(c)
	return v, err
}

func (b localManagement) sourceModels(_ context.Context, r management.RankedRequest) (*SourceInference, error) {
	b.s.mu.Lock()
	v, exists, err := b.settingsLocked(nil)
	b.s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if !exists && r.Decider == "" && r.Generator == "" {
		return SourceInferenceFromEnv(), nil
	}
	m, err := NativeInference(v, r, nil)
	if err != nil {
		return nil, err
	}
	p, err := b.publisherForInference()
	if err != nil {
		return nil, err
	}
	root := strings.TrimSuffix(strings.TrimRight(p.Endpoint, "/"), "/db/v1")
	m.AgentURL = root + "/db/v1/agents/retrieval"
	m.DecisionsURL = root + "/ai/v1/decisions"
	m.AgentToken = p.Token
	m.DecisionsToken = p.Token
	return m, nil
}

type NativeInferenceClient interface {
	SourceModelRequest(context.Context, bool, []byte) (*http.Response, error)
}

func (s *SourceInference) post(ctx context.Context, generate bool, in, out any) bool {
	if s.Native == nil {
		if generate {
			return postInference(ctx, s.AgentURL, s.AgentToken, in, out)
		}
		return postInference(ctx, s.DecisionsURL, s.DecisionsToken, in, out)
	}
	body, err := json.Marshal(in)
	if err != nil {
		return false
	}
	res, err := s.Native.SourceModelRequest(ctx, generate, body)
	if err != nil {
		return false
	}
	defer res.Body.Close()
	if res.StatusCode != 200 {
		return false
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
	return err == nil && len(data) <= 1<<20 && json.Unmarshal(data, out) == nil
}
