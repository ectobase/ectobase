// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import "encoding/json"

// Convert copies in into out through JSON; applyconfigurations mirror the
// typed API's JSON, so this copies every field the typed object sets.
func Convert(in, out any) error {
	raw, err := json.Marshal(in)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}
