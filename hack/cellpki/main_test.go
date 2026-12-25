// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/ectobase/ectobase/eri/statement"
)

// TestVolumePlugin: every host gets the certificate its volume plugin signs
// release statements with.
func TestVolumePlugin(t *testing.T) {
	out := t.TempDir()
	if err := run([]string{"--out", out, "--server", "https://192.0.2.1:30443", "--san", "192.0.2.1", "--host", "h1=192.0.2.2"}); err != nil {
		t.Fatal(err)
	}
	var files [2][]byte
	for i, ext := range []string{".crt", ".key"} {
		b, err := os.ReadFile(filepath.Join(out, "volumeplugin-h1"+ext))
		if err != nil {
			t.Fatal(err)
		}
		files[i] = b
	}
	if _, err := statement.NewSigner(files[0], files[1]); err != nil {
		t.Fatal(err)
	}
}
