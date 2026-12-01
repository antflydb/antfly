// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

package sources

import "errors"

// MicrosoftRootNotFoundError identifies only an authorized selected-root metadata
// or children probe. Account discovery and individual file 404s do not carry it.
// It is diagnostic evidence, never proof that indexed files may be deleted.
type MicrosoftRootNotFoundError struct{ cause error }

func (*MicrosoftRootNotFoundError) Error() string   { return "selected Microsoft root was not found" }
func (e *MicrosoftRootNotFoundError) Unwrap() error { return e.cause }

func microsoftSelectedRootFailure(err error) error {
	var provider *ProviderHTTPError
	if errors.As(err, &provider) && provider.Provider == ProviderMicrosoft365 && provider.Status == 404 {
		return &MicrosoftRootNotFoundError{cause: err}
	}
	return err
}
