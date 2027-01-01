// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Exercise encrypted backup and restore admission through the public Go SDK.
package main

import (
	"context"
	"encoding/json"
	"log"
	"os"
	"time"

	"github.com/antflydb/antfly/go/pkg/sdk"
	"github.com/antflydb/antfly/go/pkg/sdk/oapi"
)

func main() {
	var input struct {
		URL, Password, Table, Key string
		Request                   oapi.RestoreRequest
		Backup                    *oapi.BackupRequest
	}
	if err := json.NewDecoder(os.Stdin).Decode(&input); err != nil {
		log.Fatal(err)
	}
	c, err := sdk.NewAntflyClientWithOptions(input.URL, oapi.WithRequestEditorFn(sdk.WithBasicAuth("admin", input.Password)))
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	if b := input.Backup; b != nil {
		if err := c.BackupWithOptions(ctx, input.Table, sdk.TableBackupOptions{
			BackupID: b.BackupId, Location: b.Location, Connection: b.Connection, Format: b.Format,
		}); err != nil {
			log.Fatal(err)
		}
		return
	}
	job, err := c.Restore(ctx, input.Table, sdk.TableRestoreOptions{
		BackupID: input.Request.BackupId, Location: input.Request.Location, Connection: input.Request.Connection,
		DestinationPrimaryKeyPolicyID: input.Request.DestinationPrimaryKeyPolicyId, IdempotencyKey: input.Key,
		TableManifestSHA256: input.Request.TableManifestSha256,
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := json.NewEncoder(os.Stdout).Encode(job); err != nil {
		log.Fatal(err)
	}
}
