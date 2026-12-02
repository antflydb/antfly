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
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"time"

	"github.com/antflydb/antfly/go/pkg/sources"
	"github.com/gofrs/flock"
)

type microsoftConnectDependencies struct {
	store   sources.MicrosoftCredentialStore
	browser func(context.Context, string, string, func(string) error) (sources.MicrosoftCredential, error)
	device  func(context.Context, string, string, func(string, string) error) (sources.MicrosoftCredential, error)
	open    func(string) error
}

func connectMicrosoft(ctx context.Context, args []string, out, diagnostics io.Writer, deps microsoftConnectDependencies) error {
	if len(args) == 0 || args[0] != "microsoft-365" {
		return fmt.Errorf("usage: antfly-source connect microsoft-365 [--config FILE --connection NAME] [--service sharepoint|onedrive] [--client-id UUID] [--device-code|--no-browser]")
	}
	flags := flag.NewFlagSet("antfly-source connect microsoft-365", flag.ContinueOnError)
	flags.SetOutput(diagnostics)
	profilePath := flags.String("config", "", "existing source profile to update (otherwise print a connection JSON entry)")
	name := flags.String("connection", "microsoft-work", "connection name in the profile")
	clientID := flags.String("client-id", sources.DefaultMicrosoftSourceClientID, "Entra public client ID")
	service := flags.String("service", "sharepoint", "sharepoint or onedrive")
	device := flags.Bool("device-code", false, "use device-code sign-in instead of a loopback browser")
	noBrowser := flags.Bool("no-browser", false, "print the browser URL and wait for its loopback callback")
	if err := flags.Parse(args[1:]); err != nil {
		return err
	}
	if flags.NArg() != 0 || !regexp.MustCompile(`^[A-Za-z0-9_-]{1,128}$`).MatchString(*name) || (*service != "sharepoint" && *service != "onedrive") || (*device && *noBrowser) {
		return fmt.Errorf("invalid connection name, service or sign-in flags")
	}
	if deps.store == nil {
		deps.store = sources.OSMicrosoftCredentialStore{}
	}
	client := sources.MicrosoftPublicClient{}
	if deps.browser == nil {
		deps.browser = client.AuthorizeBrowser
	}
	if deps.device == nil {
		deps.device = client.AuthorizeDevice
	}
	if deps.open == nil {
		deps.open = openMicrosoftBrowser
	}
	var profile sources.Profile
	var original []byte
	var reference string
	if *profilePath != "" {
		path, err := filepath.EvalSymlinks(*profilePath)
		if err != nil {
			return err
		}
		path, err = filepath.Abs(path)
		if err != nil {
			return err
		}
		*profilePath = path
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		original, err = io.ReadAll(io.LimitReader(file, 1<<20+1))
		file.Close()
		if err != nil {
			return err
		}
		profile, err = decodeProfile(original)
		if err != nil {
			return err
		}
		if profile.Version != 1 {
			return fmt.Errorf("source profile must use version 1")
		}
		if existing, ok := profile.Connections[*name]; ok {
			if existing.Provider != sources.ProviderMicrosoft365 || existing.TokenEnv != "" || existing.CredentialsEnv != "" || existing.AccessKeyEnv != "" || existing.SecretKeyEnv != "" || existing.SessionTokenEnv != "" || len(existing.SecretRefs) != 0 {
				return fmt.Errorf("choose a new connection name instead of replacing another credential type")
			}
			reference = existing.MicrosoftCredential
			if reference != "" {
				prior, err := deps.store.Load(ctx, reference)
				if err != nil {
					return fmt.Errorf("existing Microsoft credential is unavailable; choose a new connection")
				}
				explicit := map[string]bool{}
				flags.Visit(func(f *flag.Flag) { explicit[f.Name] = true })
				if !explicit["service"] {
					scopes := prior.RequestedScopes
					if len(scopes) == 0 {
						scopes = prior.Scopes
					}
					if slices.Contains(scopes, "Files.Read") && !slices.Contains(scopes, "Sites.Read.All") {
						*service = "onedrive"
					}
				}
				if explicit["client-id"] && *clientID != prior.ClientID {
					return fmt.Errorf("a different client ID requires a new connection name")
				}
				*clientID = prior.ClientID
			}
		}
	}
	showDevice := func(uri, code string) error {
		_, err := fmt.Fprintf(diagnostics, "Open %s and enter code %s to sign in to Microsoft.\n", uri, code)
		return err
	}
	var credential sources.MicrosoftCredential
	var err error
	if *device {
		credential, err = deps.device(ctx, *clientID, *service, showDevice)
	} else {
		credential, err = deps.browser(ctx, *clientID, *service, func(target string) error {
			if _, err := fmt.Fprintf(diagnostics, "Continue Microsoft sign-in in your browser:\n%s\n", target); err != nil {
				return err
			}
			if *noBrowser {
				return nil
			}
			return deps.open(target)
		})
		if errors.Is(err, sources.ErrMicrosoftBrowserUnavailable) && !*noBrowser && ctx.Err() == nil {
			fmt.Fprintln(diagnostics, "Browser sign-in could not start. Trying device-code sign-in.")
			credential, err = deps.device(ctx, *clientID, *service, showDevice)
		}
	}
	if err != nil {
		return err
	}
	if credential.ClientID != *clientID {
		return fmt.Errorf("Microsoft authorization returned a different client identity")
	}
	reference, err = sources.SaveMicrosoftCredential(ctx, deps.store, reference, credential)
	if err != nil {
		return err
	}
	services := []string{"onedrive"}
	if *service == "sharepoint" {
		services = append(services, "sharepoint")
	}
	connection := sources.Connection{Provider: sources.ProviderMicrosoft365, MicrosoftCredential: reference, Services: services}
	if *profilePath != "" {
		if profile.Connections == nil {
			profile.Connections = map[string]sources.Connection{}
		}
		profile.Connections[*name] = connection
		if err := saveConnectedProfile(ctx, *profilePath, original, profile); err != nil {
			return fmt.Errorf("credential saved as %s, but profile was not updated: %w", reference, err)
		}
		_, err = fmt.Fprintf(diagnostics, "Microsoft connection %s saved in %s.\n", *name, *profilePath)
		return err
	}
	return json.NewEncoder(out).Encode(connection)
}

func saveConnectedProfile(ctx context.Context, path string, original []byte, profile sources.Profile) error {
	lock := flock.New(path + ".lock")
	locked, err := lock.TryLockContext(ctx, 100*time.Millisecond)
	if err != nil {
		return err
	}
	if !locked {
		return fmt.Errorf("profile is locked")
	}
	defer lock.Unlock()
	currentFile, err := os.Open(path)
	if err != nil {
		return err
	}
	current, err := io.ReadAll(io.LimitReader(currentFile, 1<<20+1))
	currentFile.Close()
	if err != nil {
		return err
	}
	if !bytes.Equal(current, original) {
		return fmt.Errorf("profile changed during sign-in; merge the saved credential reference into the current profile")
	}
	raw, err := json.MarshalIndent(profile, "", "  ")
	if err != nil {
		return err
	}
	if len(raw) > 1<<20 {
		return fmt.Errorf("updated profile exceeds 1 MiB")
	}
	file, err := os.CreateTemp(filepath.Dir(path), ".source-connect-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := file.Chmod(0600); err != nil {
		return err
	}
	if _, err := file.Write(append(raw, '\n')); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := file.Close(); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), path); err != nil {
		return err
	}
	directory, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

func openMicrosoftBrowser(target string) error {
	var command *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		command = exec.Command("open", target)
	case "windows":
		command = exec.Command("rundll32", "url.dll,FileProtocolHandler", target)
	default:
		command = exec.Command("xdg-open", target)
	}
	if err := command.Start(); err != nil {
		return err
	}
	go func() { _ = command.Wait() }()
	return nil
}
