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

package sources

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// AuthorizeDevice is an explicit fallback for environments without a browser
// callback. show receives only the verified Microsoft URL and bounded user code;
// the secret device code and unchecked provider message are never displayed.
func (c MicrosoftPublicClient) AuthorizeDevice(ctx context.Context, clientID, service string, show func(string, string) error) (MicrosoftCredential, error) {
	return c.authorizeDevice(ctx, clientID, service, show, func(ctx context.Context, delay time.Duration) error {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	})
}
func (c MicrosoftPublicClient) authorizeDevice(ctx context.Context, clientID, service string, show func(string, string) error, wait func(context.Context, time.Duration) error) (MicrosoftCredential, error) {
	empty := MicrosoftCredential{}
	if err := ctx.Err(); err != nil {
		return empty, err
	}
	if clientID == "" {
		clientID = DefaultMicrosoftSourceClientID
	}
	scope, err := microsoftAuthorizationScope(service)
	if err != nil {
		return empty, err
	}
	if !microsoftCredentialGUID(clientID) || show == nil {
		return empty, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	form := url.Values{"client_id": {clientID}, "scope": {"openid profile offline_access " + scope}}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://login.microsoftonline.com/organizations/oauth2/v2.0/devicecode", strings.NewReader(form.Encode()))
	if err != nil {
		return empty, err
	}
	request.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := c.restrictedClient().Do(request)
	if err != nil {
		return empty, fmt.Errorf("Microsoft device-code endpoint unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode == 429 || response.StatusCode >= 500 {
		return empty, microsoftResponseError(response)
	}
	if response.StatusCode != http.StatusOK {
		return empty, fmt.Errorf("Microsoft rejected device-code sign-in; check public-client configuration, administrator consent and device-code policy")
	}
	var device struct {
		DeviceCode      string `json:"device_code"`
		UserCode        string `json:"user_code"`
		VerificationURI string `json:"verification_uri"`
		ExpiresIn       int    `json:"expires_in"`
		Interval        int    `json:"interval"`
	}
	decoder := json.NewDecoder(response.Body)
	if decoder.Decode(&device) != nil || decoder.Decode(new(any)) != io.EOF || device.DeviceCode == "" || len(device.DeviceCode) > 64<<10 || device.UserCode == "" || len(device.UserCode) > 64 || device.ExpiresIn < 1 || device.ExpiresIn > 1800 || device.Interval < 0 || device.Interval > 60 {
		return empty, fmt.Errorf("Microsoft returned invalid device-code data")
	}
	if device.VerificationURI != "https://microsoft.com/devicelogin" && device.VerificationURI != "https://www.microsoft.com/devicelogin" {
		return empty, fmt.Errorf("Microsoft device-code verification URL was not recognized")
	}
	for _, r := range device.UserCode {
		if !(r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-') {
			return empty, fmt.Errorf("Microsoft returned an invalid device user code")
		}
	}
	ctx, expires := context.WithTimeout(ctx, time.Duration(device.ExpiresIn)*time.Second)
	defer expires()
	if err := show(device.VerificationURI, device.UserCode); err != nil {
		return empty, fmt.Errorf("Microsoft device-code instructions could not be displayed")
	}
	interval := time.Duration(device.Interval) * time.Second
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}
	for {
		if err := wait(ctx, interval); err != nil {
			return empty, err
		}
		result, err := c.token(ctx, "organizations", url.Values{"grant_type": {"urn:ietf:params:oauth:grant-type:device_code"}, "client_id": {clientID}, "device_code": {device.DeviceCode}})
		if err == nil {
			return c.authorizedCredential(ctx, result, clientID, scope, "")
		}
		var provider *ProviderHTTPError
		if errors.As(err, &provider) && (provider.Status == 429 || provider.Status >= 500) {
			return empty, err
		}
		switch result.Error {
		case "authorization_pending":
			continue
		case "slow_down":
			interval += 5 * time.Second
			continue
		case "expired_token":
			return empty, fmt.Errorf("Microsoft device code expired; start sign-in again")
		case "authorization_declined", "access_denied":
			return empty, fmt.Errorf("Microsoft denied device-code sign-in; try the browser or check administrator consent and device-code policy")
		case "invalid_client", "unauthorized_client":
			return empty, fmt.Errorf("Microsoft public client is not configured for device-code sign-in; use the browser or another client ID")
		default:
			return empty, err
		}
	}
}
