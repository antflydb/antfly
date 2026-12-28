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

//go:build darwin || linux

package sdk

import (
	"runtime"
	"syscall"
	"testing"
)

func logTenantProbeRSS(t *testing.T, phase string) {
	t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Errorf("read tenant probe peak RSS: %v", err)
		return
	}
	peak := int64(usage.Maxrss)
	if runtime.GOOS == "linux" {
		peak *= 1024
	}
	if peak <= 0 {
		t.Error("missing tenant probe peak RSS")
	}
	t.Logf("phase=%s peak_rss_bytes=%d", phase, peak)
}

func TestTenantProbeRSS(t *testing.T) { logTenantProbeRSS(t, "local") }
