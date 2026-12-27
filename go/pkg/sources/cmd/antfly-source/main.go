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

// antfly-source runs durable one-shot ingestion or its optional source companion.
// It does not require Colony or Cloud CLI.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"

	sources "github.com/antflydb/antfly/go/pkg/sources"
)

func main() {
	if err := run(); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "antfly-source:", err)
		os.Exit(1)
	}
}
func run() error {
	if len(os.Args) == 2 && (os.Args[1] == "--help" || os.Args[1] == "-h") {
		fmt.Println("antfly-source init [--url URL]\nantfly-source add google-drive --name NAME [--shared-drive-id ID] [--folder-id ID]\nantfly-source sync [--config FILE --state-dir DIR]\nOther commands include serve, search, processing, knowledge and migrate-local.")
		return nil
	}
	if len(os.Args) >= 2 && (os.Args[1] == "init" || os.Args[1] == "add") {
		return configureSource(os.Args[1], os.Args[2:])
	}
	if len(os.Args) >= 2 && os.Args[1] == "connect" {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		return connectMicrosoft(ctx, os.Args[2:], os.Stdout, os.Stderr, microsoftConnectDependencies{})
	}
	if len(os.Args) >= 2 && os.Args[1] == "coverage" {
		return coverageCommand(os.Args[2:], os.Stdout)
	}
	if len(os.Args) >= 2 && os.Args[1] == "knowledge" {
		return knowledgeCommand(os.Args[2:])
	}
	if len(os.Args) >= 2 && os.Args[1] == "search" {
		return searchCommand(os.Args[2:])
	}
	if len(os.Args) >= 2 && os.Args[1] == "processing" {
		return processingCommand(os.Args[2:])
	}
	if len(os.Args) >= 2 && os.Args[1] == "serve" {
		return serve(os.Args[2:])
	}
	if len(os.Args) >= 2 && os.Args[1] == "migrate-local" {
		return migrateLocal(os.Args[2:])
	}
	flags := flag.NewFlagSet("antfly-source sync", flag.ContinueOnError)
	knowledgeDomains := flags.String("knowledge-domains", "", "operator-controlled domain bindings JSON for private or shared knowledge tables")
	knowledgeAudience := flags.String("knowledge-audience", "", "operator assertion of one native instance audience")
	profile := flags.String("config", "", "source profile JSON")
	state := flags.String("state-dir", "", "private durable state directory")
	catalog := flags.String("catalog-out", "", "portable search catalog path")
	sourceID := flags.String("source", "", "sync only this source UUID")
	retryQuarantined := flags.Bool("retry-quarantined", false, "retry quarantined files now while reusing successful content")
	restart := flags.Bool("restart", false, "discard a failed pinned selection and enumerate afresh (retain ownership)")
	if len(os.Args) < 2 || os.Args[1] != "sync" {
		return fmt.Errorf("usage: antfly-source connect microsoft-365 [--config FILE --connection NAME] [--service sharepoint|onedrive] [--client-id UUID] [--device-code|--no-browser]; or antfly-source coverage --state-dir DIR --source UUID [--format json|csv] [--reason REASON]; or antfly-source sync --config FILE --state-dir DIR [--catalog-out FILE] [--source UUID] [--retry-quarantined] [--restart]; or antfly-source serve --config FILE --state-dir DIR --public-url URL; or antfly-source migrate-local --source ID --from-connection NAME --to-connection NAME --to-bucket BUCKET [--server URL | (--config FILE --state-dir DIR --public-url URL)] [--from-prefix PREFIX] [--to-prefix PREFIX] [--dry-run]")
	}
	if err := flags.Parse(os.Args[2:]); err != nil {
		return err
	}
	defaults := *profile == "" && *state == ""
	if defaults {
		home, err := sourceHome()
		if err != nil {
			return err
		}
		*profile = filepath.Join(home, "sources.json")
		*state = filepath.Join(home, "state")
	}
	if flags.NArg() != 0 || *profile == "" || *state == "" {
		return fmt.Errorf("config and state-dir are required")
	}
	domains, err := loadKnowledgeDomains(*knowledgeDomains)
	if err != nil {
		return err
	}
	configuration, err := loadProfile(*profile)
	if err != nil {
		return err
	}

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	runner := sources.Runner{MicrosoftGraphKey: sources.OSMicrosoftGraphKey, KnowledgeDomains: domains, KnowledgeAudience: *knowledgeAudience, Profile: configuration, StateDir: *state, CatalogPath: *catalog, Restart: *restart, SourceID: *sourceID, RetryQuarantined: *retryQuarantined}
	if defaults {
		if len(configuration.Sources) == 0 {
			return errors.New("add a source before syncing")
		}
		conn, err := activeConnection(os.Getenv("ANTFLY_URL"))
		if err != nil {
			return err
		}
		if conn.URL != "" && conn.URL != configuration.Endpoint {
			return errors.New("Antfly connection differs from initialized destination")
		}
		if len(conn.Command) > 0 {
			runner.Publisher = conn.publisher(configuration.Endpoint)
		} else if (conn.URL == "" || os.Getenv("ANTFLY_URL") != "") && os.Getenv("ANTFLY_TOKEN") != "" {
			runner.Profile.DataPlaneTokenEnv = "ANTFLY_TOKEN"
		}
	}
	runner.OnAttachmentDiagnostic = func(id string, d sources.AttachmentDiagnostic) {
		fmt.Fprintf(os.Stderr, "%s: source %q, file %q, page %d yielded no searchable text after OCR.\n", d.Code, id, d.Name, d.Page)
	}
	return runner.Sync(ctx)
}

func loadKnowledgeDomains(path string) (sources.KnowledgeDomains, error) {
	if path == "" {
		return nil, nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, sources.MaxKnowledgeDomainsBytes+1))
	if err != nil || len(data) > sources.MaxKnowledgeDomainsBytes {
		return nil, errors.New("invalid knowledge domain file")
	}
	var domains sources.KnowledgeDomains
	d := json.NewDecoder(strings.NewReader(string(data)))
	d.DisallowUnknownFields()
	if d.Decode(&domains) != nil || len(domains) == 0 || d.Decode(new(any)) != io.EOF {
		return nil, errors.New("invalid knowledge domain file")
	}
	return domains, nil
}

func loadProfile(path string) (sources.Profile, error) {
	var configuration sources.Profile
	file, err := os.Open(path)
	if err != nil {
		return configuration, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, sources.MaxProfileBytes+1))
	if err != nil {
		return configuration, err
	}
	return decodeProfile(data)
}

func decodeProfile(data []byte) (sources.Profile, error) {
	var configuration sources.Profile
	if len(data) > sources.MaxProfileBytes {
		return configuration, fmt.Errorf("source profile exceeds 64 MiB")
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&configuration); err != nil {
		return configuration, fmt.Errorf("invalid source profile: %w", err)
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		return configuration, fmt.Errorf("source profile must contain exactly one JSON value")
	}
	return configuration, nil
}
