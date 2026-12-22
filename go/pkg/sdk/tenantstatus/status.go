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

// Package tenantstatus decodes operator status headers independently of
// the generated application client.
package tenantstatus

import (
	"errors"
	"net/http"
)

const RankedSQLHeader = "X-Antfly-Tenant-Ranked-SQL"

// RankedSQLState reports the live QuePaxa catalog read capability.
// A status sample is informational. Each snapshot checks the voters again.
type RankedSQLState string

const (
	RankedSQLUnknown RankedSQLState = ""
	RankedSQLPending RankedSQLState = "pending"
	RankedSQLReady   RankedSQLState = "1"
)

// ParseRankedSQL distinguishes an older or non-QuePaxa ingress from
// an explicit pending result. Only a single v1 acknowledgement proves readiness.
func ParseRankedSQL(h http.Header) (RankedSQLState, error) {
	values := h.Values(RankedSQLHeader)
	if len(values) == 0 {
		return RankedSQLUnknown, nil
	}
	if len(values) == 1 {
		switch state := RankedSQLState(values[0]); state {
		case RankedSQLPending, RankedSQLReady:
			return state, nil
		}
	}
	return RankedSQLUnknown, errors.New("unsupported tenant ranked SQL capability")
}
