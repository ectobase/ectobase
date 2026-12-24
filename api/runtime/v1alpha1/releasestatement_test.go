// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"slices"
	"testing"
)

func TestReleaseStatementKeys(t *testing.T) {
	for key, want := range map[string]int64{
		ReleaseStatementKey(1):                                       1,
		ReleaseStatementKey(12):                                      12,
		"runtime.ectobase.dev/release-statement.":                    0,
		"runtime.ectobase.dev/release-statement":                     0,
		"runtime.ectobase.dev/release-statement.0":                   0,
		"runtime.ectobase.dev/release-statement.-1":                  0,
		"runtime.ectobase.dev/release-statement.+1":                  0,
		"runtime.ectobase.dev/release-statement.01":                  0,
		"runtime.ectobase.dev/release-statement.x":                   0,
		"runtime.ectobase.dev/release-statement.9223372036854775808": 0,
		"example.com/release-statement.1":                            0,
	} {
		if got, ok := ReleaseStatementRevision(key); ok != (want != 0) || ok && got != want {
			t.Errorf("%s: revision %d, %v; want %d", key, got, ok, want)
		}
	}
	annotations := map[string]string{ReleaseStatementKey(10): "c", ReleaseStatementKey(2): "b", ReleaseStatementKey(1): "a", "x": "y"}
	if got := ReleaseStatements(annotations); !slices.Equal(got, []int64{1, 2, 10}) {
		t.Errorf("ReleaseStatements = %v", got)
	}
}
