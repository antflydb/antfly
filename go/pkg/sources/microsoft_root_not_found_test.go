// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

package sources

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestMicrosoftRootNotFoundEvidenceIsSpecificToSelectedRoot(t *testing.T) {
	for _, scenario := range []string{"root-metadata", "root-children", "own-drive", "file"} {
		t.Run(scenario, func(t *testing.T) {
			fixture := newMicrosoftConnectorFixture(t)
			base := fixture.connector.HTTPClient.Transport
			path := "/v1.0/drives/drive/items/root"
			switch scenario {
			case "root-children":
				path += "/children"
			case "own-drive":
				path = "/v1.0/me/drive"
			case "file":
				path = "/v1.0/drives/drive/items/file"
			}
			fixture.connector.HTTPClient.Transport = microsoftTestTransport(func(r *http.Request) (*http.Response, error) {
				if r.URL.Path == path {
					return microsoftTestResponse(404, `{}`), nil
				}
				return base.RoundTrip(r)
			})
			if scenario == "own-drive" {
				fixture.request.Config = json.RawMessage(`{"drive_id":"drive","folder_item_id":"root"}`)
				fixture.connector.AccessTokenSnapshot = func(context.Context) (TokenSnapshot, error) {
					return TokenSnapshot{Bearer: "test", Expiry: time.Now().Add(time.Hour), TenantID: "tenant", ObjectID: "user", GrantedScopes: []string{"Files.Read"}}, nil
				}
			}
			var err error
			if scenario == "file" {
				snapshot, snapshotErr := fixture.connector.microsoftSnapshot(t.Context(), true)
				require.NoError(t, snapshotErr)
				_, err = fixture.connector.microsoftItem(t.Context(), snapshot, "drive", "file")
			} else {
				err = fixture.connector.AuthorizeMicrosoftRoot(t.Context(), fixture.request)
			}
			require.Error(t, err)
			var provider *ProviderHTTPError
			require.ErrorAs(t, err, &provider)
			require.Equal(t, 404, provider.Status)
			var missing *MicrosoftRootNotFoundError
			require.Equal(t, scenario == "root-metadata" || scenario == "root-children", errors.As(err, &missing))
		})
	}
}
