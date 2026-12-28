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

package oapi

import (
	"errors"
	"io"
	"net/http"

	"github.com/antflydb/antfly/go/pkg/sdk/admission"
)

const artifactModelMaxResponseBytes = 1 << 20

// ArtifactModelNoReplayDoer is the contract for custom model transports.
// Implementations must not redirect or retry a possibly delivered PATCH.
// Supply an ordinary *http.Client to have the SDK enforce this policy.
type ArtifactModelNoReplayDoer interface {
	DoArtifactModelNoReplay(*http.Request) (*http.Response, error)
}

// A redirect can replay a delivered PATCH or replace its reply with a
// successful GET. Keep the caller's pool and timeout, and apply this
// operation's policy after request editors have run.
func (c *Client) executeArtifactModelRequest(request *http.Request, editors []RequestEditorFn) (*http.Response, error) {
	if err := c.applyEditors(request.Context(), request, editors); err != nil {
		if request.Body != nil {
			_ = request.Body.Close()
		}
		return nil, err
	}
	doer := c.Client
	request.GetBody = nil

	var response *http.Response
	var err error
	if owner, ok := doer.(*admission.Client); ok {
		response, err = owner.DoOperation(request, sendArtifactModelRequest)
	} else {
		response, err = sendArtifactModelRequest(request, doer)
	}
	if err != nil {
		return response, err
	}
	// Bound the admitted body. Even an early size rejection must let
	// its owner cancel the request before joining the transport's Close.
	return boundNoReplayResponse(response, artifactModelMaxResponseBytes, "artifact model replacement")
}

func sendArtifactModelRequest(request *http.Request, doer admission.Doer) (*http.Response, error) {
	switch client := doer.(type) {
	case *http.Client:
		owned := *client
		owned.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
		return owned.Do(request)
	case ArtifactModelNoReplayDoer:
		return client.DoArtifactModelNoReplay(request)
	default:
		if request.Body != nil {
			_ = request.Body.Close()
		}
		return nil, errors.New("artifact model custom transport must implement ArtifactModelNoReplayDoer")
	}
}

// ParseReplaceArtifactModelResponse also accepts responses supplied
// directly by the caller, without the bounded transport.
func readArtifactModelResponseBody(body io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(body, artifactModelMaxResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > artifactModelMaxResponseBytes {
		return nil, errors.New("artifact model replacement response exceeds 1 MiB")
	}
	return data, nil
}

// Both success codes require JSON, even if a proxy omitted the media
// type. Do not interpret null, a job under 200 or a zero ID as success.
func checkArtifactModelResponse(response *ReplaceArtifactModelResponse) (*ReplaceArtifactModelResponse, error) {
	switch status := response.StatusCode(); status {
	case http.StatusOK:
		if response.JSON200 == nil || *response.JSON200 == nil || len(*response.JSON200) != 0 {
			return nil, errors.New("expected an empty artifact replacement object")
		}
	case http.StatusAccepted:
		if response.JSON202 == nil || response.JSON202.JobId == 0 {
			return nil, errors.New("artifact reprocess job is missing a valid ID")
		}
	default:
		if status >= 200 && status < 300 {
			return nil, errors.New("unexpected artifact replacement success status")
		}
	}
	return response, nil
}
