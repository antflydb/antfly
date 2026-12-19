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
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	sources "github.com/antflydb/antfly/go/pkg/sources"
	"github.com/gofrs/flock"
	"github.com/google/uuid"
)

func sourceHome() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(home, ".config", "antfly", "sources"), nil
}

func configureSource(action string, args []string) error {
	home, err := sourceHome()
	if err != nil {
		return err
	}
	if err = os.MkdirAll(home, 0700); err != nil {
		return err
	}
	path := filepath.Join(home, "sources.json")
	lock := flock.New(path + ".lock")
	ok, err := lock.TryLock()
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("another source configuration update is running")
	}
	defer lock.Unlock()
	var profile sources.Profile
	if action == "init" {
		flags := flag.NewFlagSet("antfly-source init", flag.ContinueOnError)
		endpoint := flags.String("url", os.Getenv("ANTFLY_URL"), "Antfly API URL")
		if err := flags.Parse(args); err != nil {
			return err
		}
		if flags.NArg() != 0 {
			return errors.New("usage: antfly-source init [--url URL]")
		}
		if _, err := os.Lstat(path); err == nil {
			return fmt.Errorf("already initialized at %s", path)
		} else if !os.IsNotExist(err) {
			return err
		}
		conn, err := activeConnection(*endpoint)
		if err != nil {
			return err
		}
		url := conn.URL
		if url == "" {
			url = "http://localhost:8080/db/v1"
		}
		if !strings.HasSuffix(url, "/db/v1") {
			url += "/db/v1"
		}
		if err := sources.ValidateEndpoint(url); err != nil {
			return err
		}
		profile = sources.Profile{Version: 1, Endpoint: url, Connections: map[string]sources.Connection{}, Principals: []string{"local:" + uuid.NewString()}}
	} else {
		profile, err = loadProfile(path)
		if err != nil {
			return fmt.Errorf("run antfly-source init first: %w", err)
		}
		if err := addSource(&profile, args); err != nil {
			return err
		}
	}
	data, err := json.MarshalIndent(profile, "", "  ")
	if err != nil {
		return err
	}
	if len(data) >= sources.MaxProfileBytes {
		return errors.New("source profile exceeds 64 MiB")
	}
	f, err := os.CreateTemp(home, ".sources-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(append(data, '\n')); err != nil {
		f.Close()
		return err
	}
	if err = f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

func addSource(profile *sources.Profile, args []string) error {
	if len(args) == 0 || args[0] != "google-drive" {
		return errors.New("usage: antfly-source add google-drive --name NAME [--folder-id ID] [--shared-drive-id ID]")
	}
	flags := flag.NewFlagSet("antfly-source add google-drive", flag.ContinueOnError)
	name := flags.String("name", "", "source alias")
	folder := flags.String("folder-id", "", "Drive folder (defaults to root)")
	drive := flags.String("shared-drive-id", "", "shared Drive ID")
	credentials := flags.String("credentials-env", "ANTFLY_GOOGLE_CREDENTIALS", "environment variable holding Google credential JSON")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || !regexp.MustCompile("^[a-z][a-z0-9_-]{0,62}$").MatchString(*name) || *name == "all" {
		return errors.New("choose a lowercase source name other than all")
	}
	if !regexp.MustCompile("^[A-Za-z_][A-Za-z0-9_]*$").MatchString(*credentials) {
		return errors.New("invalid credentials environment variable")
	}
	if len(profile.Principals) == 0 || len(profile.Sources) >= sources.MaxProfileSources {
		return errors.New("a local reader and a free source slot are required")
	}
	for _, s := range profile.Sources {
		if s.Alias == *name {
			return fmt.Errorf("source %q already exists", *name)
		}
	}
	if *folder == "" {
		*folder = *drive
		if *folder == "" {
			*folder = "root"
		}
	}
	cfg, err := json.Marshal(sources.CollaborationConfig{Resource: "drive", FolderID: *folder, SharedDriveID: *drive})
	if err != nil {
		return err
	}
	connector := sources.CollaborationConnector{ProviderName: sources.ProviderGoogleWorkspace, Services: []string{"drive"}}
	if err := connector.Validate(context.Background(), sources.Request{Mode: sources.ImportModeSource, Config: cfg}); err != nil {
		return err
	}
	id := uuid.NewString()
	if profile.Connections == nil {
		profile.Connections = map[string]sources.Connection{}
	}
	profile.Connections[id] = sources.Connection{Provider: sources.ProviderGoogleWorkspace, Services: connector.Services, CredentialsEnv: *credentials}
	profile.Sources = append(profile.Sources, sources.Source{ID: id, Alias: *name, Connection: id, Table: "source_" + strings.ReplaceAll(id, "-", ""), Config: cfg, Permissions: &sources.Permissions{Readers: profile.Principals}})
	return nil
}
