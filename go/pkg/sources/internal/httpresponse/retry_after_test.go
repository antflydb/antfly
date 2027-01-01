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

package httpresponse

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestRetryDeadlineSaturatesWithoutShorteningProviderDelay(t *testing.T) {
	now := time.Unix(1700000000, 0)
	const maxSeconds = int64(math.MaxInt64 / time.Second)
	for _, value := range []string{
		strconv.FormatInt(maxSeconds, 10),
		strconv.FormatInt(maxSeconds+1, 10),
		"9223372036854775808",
		"18446744073709551615",
		strings.Repeat("9", 1000),
	} {
		if got := RetryDeadline([]string{value}, now).Sub(now); got != time.Duration(maxSeconds)*time.Second {
			t.Errorf("%d-digit delay became %v", len(value), got)
		}
		if !RetryAt([]string{value}, now).IsZero() {
			t.Error("exported a delay beyond the one-day limit")
		}
	}
	for _, value := range []string{"-1", "+1", "0", "1.0", strings.Repeat("9", 1000) + "s"} {
		if !RetryDeadline([]string{value}, now).IsZero() {
			t.Errorf("accepted invalid %d-byte delay", len(value))
		}
	}
}
