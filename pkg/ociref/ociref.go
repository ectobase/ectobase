// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ociref parses the OCI references that name a Volume's source, an
// OCI disk artifact (docs/oci-disk-artifact.md). The API validates a
// source's reference with it; the volumeprovider sends the backend the
// reference it normalizes, and looks up registry credentials by its
// registry. It wraps github.com/distribution/reference, the reference
// grammar Docker, containerd and the distribution registry share.
package ociref

import (
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/distribution/reference"
	"github.com/opencontainers/go-digest"
)

// Parse parses s as an OCI reference that names a tag, a digest or both. A
// short name is normalized as Docker does: "ubuntu:24.04" is
// "docker.io/library/ubuntu:24.04". The result's String is the normalized
// reference. A reference with neither a tag nor a digest is refused: an
// import of whatever "latest" is at pull time could not be repeated. An
// error names the part of s that is wrong: the scheme, the digest, the tag
// or the repository name.
func Parse(s string) (reference.Named, error) {
	ref, err := reference.ParseNormalizedNamed(s)
	if err != nil {
		return nil, fmt.Errorf("not an OCI reference: %w", diagnose(s, err))
	}
	_, tagged := ref.(reference.Tagged)
	_, digested := ref.(reference.Digested)
	if !tagged && !digested {
		return nil, errors.New("the reference names neither a tag nor a digest")
	}
	return ref, nil
}

// Registry is the registry host of ref, with its port when it has one:
// "docker.io" for a Docker Hub reference.
func Registry(ref reference.Named) string {
	return reference.Domain(ref)
}

// Digest is the digest ref pins, or "" when it names a tag only.
func Digest(ref reference.Named) string {
	if d, ok := ref.(reference.Digested); ok {
		return d.Digest().String()
	}
	return ""
}

// anchoredTag matches a whole tag.
var anchoredTag = regexp.MustCompile(`^` + reference.TagRegexp.String() + `$`)

// maxTagLength is the longest tag the OCI distribution spec allows.
const maxTagLength = 128

// diagnose explains why s does not parse, naming the part that is wrong:
// the scheme, the digest, the tag or the repository name. err is the
// parser's error, returned when no part can be blamed.
func diagnose(s string, err error) error {
	if s == "" {
		return errors.New("it is empty")
	}
	if scheme, _, ok := strings.Cut(s, "://"); ok {
		return fmt.Errorf("it has a scheme (%q); drop it", scheme+"://")
	}
	name, dgst, digested := strings.Cut(s, "@")
	if digested {
		if _, derr := digest.Parse(dgst); derr != nil {
			return fmt.Errorf("the digest %q is malformed: %w", dgst, derr)
		}
	}
	if i := strings.LastIndex(name, ":"); i > strings.LastIndex(name, "/") {
		tag := name[i+1:]
		name = name[:i]
		switch {
		case len(tag) > maxTagLength:
			return fmt.Errorf("the tag %q is malformed: a tag is at most %d characters", tag, maxTagLength)
		case !anchoredTag.MatchString(tag):
			return fmt.Errorf("the tag %q is malformed: a tag has only letters, digits, '_', '.' and '-', and does not start with '.' or '-'", tag)
		}
	}
	if _, nerr := reference.ParseNormalizedNamed(name); nerr != nil {
		return malformedName(name, nerr)
	}
	return err
}

// malformedName blames the repository name for err.
func malformedName(name string, err error) error {
	why := strings.TrimPrefix(err.Error(), reference.ErrReferenceInvalidFormat.Error()+": ")
	if why == reference.ErrReferenceInvalidFormat.Error() {
		why = "a repository name is lowercase path components of letters, digits and separators, after an optional registry host"
	}
	return fmt.Errorf("the repository name %q is malformed: %s", name, why)
}
