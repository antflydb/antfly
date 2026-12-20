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
	"encoding/json"
	"errors"
)

// TenantStatement is a single-row INSERT, or an UPDATE or DELETE by exact _id.
// The first statement names the anchor. Every table/key pair must be distinct.
type TenantStatement struct {
	Statement  string            `json:"statement"`
	Parameters []json.RawMessage `json:"parameters,omitempty"`
}

type TenantTransactionResult struct {
	ID           string `json:"id"`
	RowsAffected int    `json:"rows_affected"`
	Status       string `json:"status"`
}

// CommitTenantTransaction atomically commits the statements and a retry receipt.
// The server's transaction_limits default to 128 statements and 8 tables.
// A deployment may raise these to 4096 and 64, subject to request and storage limits.
// On an ambiguous error retry the same input and ID under the same grant.
// "recorded" confirms a prior decision. Visibility can still be pending.
func (c *AntflyClient) CommitTenantTransaction(ctx context.Context, table, id string, statements []TenantStatement) (*TenantTransactionResult, error) {
	if !tenantJobID.MatchString(id) || len(statements) == 0 || len(statements) > 4096 {
		return nil, errors.New("invalid tenant transaction")
	}
	for _, s := range statements {
		if len(s.Statement) == 0 || len(s.Statement) > 16384 {
			return nil, errors.New("invalid tenant transaction statement")
		}
	}
	payload := struct {
		ID         string            `json:"id"`
		Statements []TenantStatement `json:"statements"`
	}{id, statements}
	var result TenantTransactionResult
	if err := c.tenantWork(ctx, table, "COMMIT TENANT TRANSACTION", "transaction", payload, &result); err != nil {
		return nil, err
	}
	if result.ID != id || result.RowsAffected != len(statements) {
		return nil, errTenantDelivery
	}
	switch result.Status {
	case "committed", "committed_pending", "committed_repair_required", "recorded":
		return &result, nil
	default:
		return nil, errTenantDelivery
	}
}
