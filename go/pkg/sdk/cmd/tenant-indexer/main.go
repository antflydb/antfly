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

// Command tenant-indexer stages immutable tenant publications from a trusted
// queue of complete snapshots. An optional issuer policy authorizes
// conditional rotation of one already-enabled credential grant.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk"
	jsonv2 "github.com/go-json-experiment/json"
)

func run(ctx context.Context, in io.Reader, out io.Writer, c *sdk.AntflyClient, target *sdk.TenantIndexPromotion) error {
	jobs := bufio.NewScanner(in)
	jobs.Buffer(make([]byte, 65536), 64<<20)
	done := json.NewEncoder(out)
	for line := 1; jobs.Scan(); line++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		var job sdk.TenantIndexJob
		if err := jsonv2.Unmarshal(jobs.Bytes(), &job, jsonv2.RejectUnknownMembers(true)); err != nil {
			return fmt.Errorf("invalid snapshot at line %d", line)
		}
		var ref *sdk.TenantPublication
		var err error
		if target != nil {
			ref, err = c.PublishTenantIndex(ctx, job, *target)
		} else {
			ref, err = c.StageTenantIndex(ctx, job)
		}
		if err != nil {
			return fmt.Errorf("publishing snapshot at line %d: %w", line, err)
		}
		if err := done.Encode(struct {
			Scope       sdk.TenantIndexScope   `json:"scope"`
			Publication *sdk.TenantPublication `json:"publication"`
		}{job.Scope, ref}); err != nil {
			return err
		}
	}
	return jobs.Err()
}

func applyAccess(ctx context.Context, c *sdk.AntflyClient, raw []byte, revoke bool) (uint64, error) {
	if revoke {
		var change struct {
			TenantID    string                `json:"tenant_id"`
			Principal   string                `json:"principal"`
			Publication sdk.TenantPublication `json:"publication"`
			IDs         []string              `json:"ids"`
		}
		if jsonv2.Unmarshal(raw, &change, jsonv2.RejectUnknownMembers(true)) != nil {
			return 0, errors.New("invalid contribution withdrawal")
		}
		return c.RevokeTenantContributions(ctx, change.TenantID, change.Principal, change.Publication, change.IDs...)
	}
	var policy sdk.TenantContributionAccess
	if jsonv2.Unmarshal(raw, &policy, jsonv2.RejectUnknownMembers(true)) != nil || policy.Allow == nil {
		return 0, errors.New("invalid contribution policy")
	}
	return c.SetTenantContributionAccess(ctx, policy)
}

func start() error {
	base := flag.String("url", "", "trusted HTTPS origin")
	policy := flag.String("promotion-policy", "", "path to issuer-controlled publication policy")
	access := flag.String("access-policy", "", "issuer JSON granting specific revisions in a staged publication")
	revoke := flag.String("revoke", "", "issuer JSON withdrawing contribution IDs from a publication")
	flag.Parse()
	if *access != "" && *revoke != "" || *policy != "" && (*access != "" || *revoke != "") {
		return errors.New("choose one issuer operation")
	}
	var target *sdk.TenantIndexPromotion
	if *policy != "" {
		raw, err := os.ReadFile(*policy)
		if err != nil {
			return err
		}
		target = new(sdk.TenantIndexPromotion)
		if jsonv2.Unmarshal(raw, target, jsonv2.RejectUnknownMembers(true)) != nil {
			return errors.New("invalid issuer policy")
		}
	}
	token := strings.TrimSpace(os.Getenv("ANTFLY_INDEXER_TOKEN"))
	u, err := url.Parse(*base)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") || token == "" {
		return errors.New("provide -url and ANTFLY_INDEXER_TOKEN")
	}
	client := sdk.NewHybridTLSHTTPClient(nil)
	defer client.CloseIdleConnections()
	client.Timeout = 30 * time.Second
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	c, err := sdk.NewAntflyClientWithToken(*base, client, token)
	if err != nil {
		return err
	}
	defer c.Close()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if *access != "" || *revoke != "" {
		path := *access
		if *revoke != "" {
			path = *revoke
		}
		file, err := os.Open(path)
		if err != nil {
			return err
		}
		defer file.Close()
		raw, err := io.ReadAll(io.LimitReader(file, (32<<20)+1))
		if err != nil || len(raw) > 32<<20 {
			return errors.New("invalid contribution file")
		}
		version, err := applyAccess(ctx, c, raw, *revoke != "")
		if err != nil {
			return err
		}
		return json.NewEncoder(os.Stdout).Encode(map[string]uint64{"grant_version": version})
	}
	stop := context.AfterFunc(ctx, func() { _ = os.Stdin.Close() })
	defer stop()
	return run(ctx, os.Stdin, os.Stdout, c, target)
}
func main() {
	if err := start(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
