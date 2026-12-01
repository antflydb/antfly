package sources

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/zalando/go-keyring"
)

func TestMicrosoftGraphKeyringPersistsSmallIsolatedKeys(t *testing.T) {
	keyring.MockInit()
	source := Source{ID: "source"}
	key, err := OSMicrosoftGraphKey(t.Context(), source)
	require.NoError(t, err)
	require.Len(t, key, 32)
	repeated, err := OSMicrosoftGraphKey(t.Context(), source)
	require.NoError(t, err)
	require.Equal(t, key, repeated)
	other, err := OSMicrosoftGraphKey(t.Context(), Source{ID: "other"})
	require.NoError(t, err)
	require.NotEqual(t, key, other)
	raw, err := keyring.Get(microsoftGraphKeyService, microsoftGraphHash([]byte(source.ID)))
	require.NoError(t, err)
	require.Len(t, raw, 43)
	require.NoError(t, keyring.Set(microsoftGraphKeyService, microsoftGraphHash([]byte(source.ID)), "invalid-key"))
	_, err = OSMicrosoftGraphKey(t.Context(), source)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	raw, err = keyring.Get(microsoftGraphKeyService, microsoftGraphHash([]byte(source.ID)))
	require.NoError(t, err)
	require.Equal(t, "invalid-key", raw, "corrupt keys are never silently replaced")
	keyring.MockInitWithError(errors.New("PRIVATE_BACKEND_ERROR"))
	_, err = OSMicrosoftGraphKey(t.Context(), source)
	require.ErrorIs(t, err, errMicrosoftGraphState)
	require.NotContains(t, err.Error(), "PRIVATE_")
	keyring.MockInit()
}
