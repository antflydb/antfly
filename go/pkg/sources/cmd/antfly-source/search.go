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
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources"
)

const maxVectorFileBytes = 1 << 20

// Search and processing use ordinary native APIs. Neither command installs a
// second retrieval endpoint or reuses provider credentials as data-plane auth.
func searchCommand(args []string) error {
	return searchCommandTo(args, os.Stdout)
}

func searchCommandTo(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("antfly-source search", flag.ContinueOnError)
	allowScan := flags.Bool("allow-scan", false, "permit bounded original-value verification on tables without indexed scope predicates")
	maxDocs := flags.Int("max-verify-documents", 10000, "maximum source documents verified per shard")
	maxBytes := flags.Int("max-verify-bytes", 64<<20, "maximum original bytes verified per shard")
	explain := flags.Bool("explain", false, "print the bounded native query without executing it")
	path := flags.String("catalog", "", "portable catalog JSON")
	sourceID := flags.String("source", "", "source identity")
	stream := flags.String("stream", "", "stream name (or unique per-mode default)")
	mode := flags.String("mode", "semantic", "semantic or full_text")
	query := flags.String("query", "", "query text")
	vectorFile := flags.String("vector", "", "JSON file up to 1 MiB containing vector, vector_space and optional require_snapshot")
	published := flags.Bool("require-published", false, "require native published read evidence for full-text or external vector search")
	tokenEnv := flags.String("token-env", "ANTFLY_TOKEN", "data-plane token environment reference")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return fmt.Errorf("unexpected arguments")
	}
	catalogFile, err := os.Open(*path)
	if err != nil {
		return err
	}
	defer catalogFile.Close()
	raw, err := io.ReadAll(io.LimitReader(catalogFile, sources.MaxCatalogBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > sources.MaxCatalogBytes {
		return fmt.Errorf("catalog exceeds budget")
	}
	var catalog sources.Catalog
	if err = json.Unmarshal(raw, &catalog); err != nil {
		return err
	}
	if catalog.Version != 2 {
		return fmt.Errorf("unsupported catalog version")
	}
	var binding *sources.Binding
	for i := range catalog.Sources {
		if catalog.Sources[i].ID == *sourceID {
			binding = &catalog.Sources[i]
			break
		}
	}
	if binding == nil {
		return fmt.Errorf("source not found")
	}
	request := sources.SearchRequest{Stream: *stream, Mode: *mode, Text: *query, RequirePublished: *published}
	if *allowScan {
		request.Verification = &sources.SearchVerification{AllowScan: true, MaxDocuments: *maxDocs, MaxBytes: *maxBytes}
	}
	if *vectorFile != "" {
		file, err := os.Open(*vectorFile)
		if err != nil {
			return err
		}
		defer file.Close()
		data, err := io.ReadAll(io.LimitReader(file, maxVectorFileBytes+1))
		if err != nil {
			return err
		}
		if len(data) > maxVectorFileBytes {
			return fmt.Errorf("vector file exceeds 1 MiB")
		}
		// Keep the existing snapshot requirement without letting a vector
		// file change the command's query, scan policy or response budgets.
		var input struct {
			Vector          []float32            `json:"vector"`
			VectorSpace     *sources.VectorSpace `json:"vector_space"`
			RequireSnapshot bool                 `json:"require_snapshot"`
		}
		if err = json.Unmarshal(data, &input); err != nil {
			return err
		}
		if len(input.Vector) == 0 || input.VectorSpace == nil {
			return fmt.Errorf("vector file requires vector and vector_space")
		}
		request.Vector = input.Vector
		request.VectorSpace = input.VectorSpace
		request.RequireSnapshot = input.RequireSnapshot
	}
	if *explain {
		raw, err := sources.BuildSearchQuery(*binding, request)
		if err != nil {
			return err
		}
		_, err = out.Write(append(raw, '\n'))
		return err
	}
	publisher := &sources.Publisher{Endpoint: catalog.Endpoint, Token: os.Getenv(*tokenEnv)}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	result, err := publisher.Search(ctx, *binding, request)
	if err != nil {
		return err
	}
	_, err = out.Write(append(result, '\n'))
	return err
}
func processingCommand(args []string) error {
	flags := flag.NewFlagSet("antfly-source processing", flag.ContinueOnError)
	private := flags.String("knowledge-domains", "", "operator-controlled domain bindings JSON for private or shared knowledge tables")
	audience := flags.String("knowledge-audience", "", "operator assertion of one native instance audience")
	path := flags.String("config", "", "source profile JSON")
	state := flags.String("state", "", "optional existing runner state directory for discovery publication")
	sourceID := flags.String("source", "", "source identity")
	schemaPlan := flags.Bool("plan-schema", false, "Show the proposed substring schema and existing full-text rebuild candidates")
	apply := flags.Bool("apply", false, "create missing native processing indexes and backfill without provider acquisition")
	if err := flags.Parse(args); err != nil {
		return err
	}
	profile, err := loadProfile(*path)
	if err != nil {
		return err
	}
	domains, err := loadKnowledgeDomains(*private)
	if err != nil {
		return err
	}
	approved, err := domains.ProcessingAudience(profile, *sourceID, *audience)
	if err != nil {
		return err
	}
	publisher := &sources.Publisher{Endpoint: profile.Endpoint, Token: os.Getenv(profile.DataPlaneTokenEnv)}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for _, source := range profile.Sources {
		if source.ID != *sourceID {
			continue
		}
		if *schemaPlan {
			if *apply {
				return fmt.Errorf("--plan-schema and --apply are mutually exclusive")
			}
			if source.Processing == nil || len(source.Processing.SubstringFields) == 0 {
				return json.NewEncoder(os.Stdout).Encode(sources.SubstringSchemaPlan{ChangedFields: []string{}})
			}
			plan, err := publisher.PreviewSubstringSchema(ctx, source.Table, source.Processing.SubstringFields)
			if err != nil {
				return err
			}
			return json.NewEncoder(os.Stdout).Encode(plan)
		}
		if *apply {
			if len(domains) > 0 {
				if err = publisher.EnsureTable(ctx, source.Knowledge.Entities[0].Table); err != nil {
					return err
				}
			}
			if err = publisher.EnsureProfileTable(ctx, source.Table, profile.Sources); err != nil {
				return err
			}
			if err = sources.ReconcileSourceSearch(ctx, publisher, source, approved); err != nil {
				return err
			}
			if *state != "" {
				runner := sources.Runner{KnowledgeDomains: domains, KnowledgeAudience: *audience, Profile: profile, StateDir: *state, Publisher: publisher}
				if err := runner.RefreshSearchDiscovery(ctx, source.ID); err != nil {
					return err
				}
			}
		}
		return json.NewEncoder(os.Stdout).Encode(sources.ObserveSearch(ctx, publisher, sources.Binding{SearchVersion: source.SearchVersion, Table: source.Table, Streams: source.Streams, Artifacts: source.Artifacts}))
	}
	return fmt.Errorf("source not found")
}
