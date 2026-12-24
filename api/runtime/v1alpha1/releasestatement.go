// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package v1alpha1

import (
	"slices"
	"strconv"
	"strings"
)

// ReleaseStatementKey is the annotation of the release statement about binding
// revision (AnnotationReleaseStatement).
func ReleaseStatementKey(revision int64) string {
	return AnnotationReleaseStatement + strconv.FormatInt(revision, 10)
}

// ReleaseStatementRevision is the binding revision of the annotation key; ok is
// false if key is no release statement's as ReleaseStatementKey writes it.
func ReleaseStatementRevision(key string) (revision int64, ok bool) {
	text, found := strings.CutPrefix(key, AnnotationReleaseStatement)
	revision, err := strconv.ParseInt(text, 10, 64)
	return revision, found && err == nil && revision > 0 && ReleaseStatementKey(revision) == key
}

// ReleaseStatements are the binding revisions annotations carry a release
// statement about, sorted.
func ReleaseStatements(annotations map[string]string) []int64 {
	var revisions []int64
	for key := range annotations {
		if r, ok := ReleaseStatementRevision(key); ok {
			revisions = append(revisions, r)
		}
	}
	slices.Sort(revisions)
	return revisions
}
