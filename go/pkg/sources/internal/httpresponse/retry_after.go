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
	"net/http"
	"strconv"
	"strings"
	"time"
)

// RetryAt returns a single valid HTTP retry deadline within the public one-day limit.
func RetryAt(values []string, now time.Time) time.Time {
	at := RetryDeadline(values, now)
	if at.Sub(now) > 24*time.Hour {
		return time.Time{}
	}
	return at
}

// RetryDeadline retains the entire embargo for read admission. Discarding
// a delay above the public limit could cause an immediate retry.
func RetryDeadline(values []string, now time.Time) time.Time {
	if len(values) != 1 {
		return time.Time{}
	}
	value := strings.Trim(values[0], " \t")
	if value == "" {
		return time.Time{}
	}
	if value[0] >= '0' && value[0] <= '9' {
		for i := range len(value) {
			if value[i] < '0' || value[i] > '9' {
				return time.Time{}
			}
		}
		// Only digits reach this point. ParseInt saturates on overflow.
		// Clamp whole seconds before converting to nanoseconds.
		seconds, _ := strconv.ParseInt(value, 10, 64)
		if seconds == 0 {
			return time.Time{}
		}
		const maxSeconds = int64(math.MaxInt64 / time.Second)
		return now.Add(time.Duration(min(seconds, maxSeconds)) * time.Second)
	}
	return httpRetryDate(value, now)
}

// Parse only HTTP wire formats. http.ParseTime also accepts fractional
// seconds and local time zones in obsolete dates.
func httpRetryDate(value string, now time.Time) time.Time {
	var buf [len("Wednesday, 02-Jan-06 15:04:05 GMT")]byte
	if len(value) > len(buf) {
		return time.Time{}
	}
	const rfc850 = "Monday, 02-Jan-06 15:04:05 GMT"
	layout := rfc850
	switch strings.IndexByte(value, ',') {
	case 3:
		layout = http.TimeFormat
	case -1:
		layout = time.ANSIC
		if len(value) == len(time.ANSIC) && value[8] == '0' {
			layout = "Mon Jan 02 15:04:05 2006"
		}
	}
	at, err := time.Parse(layout, value)
	if err != nil {
		return time.Time{}
	}
	if layout == rfc850 {
		// HTTP resolves two-digit years against a sliding 50-year window.
		latest := now.UTC().AddDate(50, 0, 0)
		year := latest.Year() - (latest.Year()-at.Year()%100)%100
		at = at.AddDate(year-at.Year(), 0, 0)
		if at.After(latest) {
			return time.Time{}
		}
	}
	if !at.After(now) || string(at.AppendFormat(buf[:0], layout)) != value {
		return time.Time{}
	}
	return at
}
