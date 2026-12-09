// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package ociref parses the OCI references that name a Volume's source, an
// OCI disk artifact (docs/oci-disk-artifact.md). The API validates a
// source's reference with it; the volumepoollet sends the backend the
// reference it normalizes, and looks up registry credentials by its
// registry. It wraps github.com/distribution/reference, the reference
// grammar Docker, containerd and the distribution registry share.
package ociref

import (
	"errors"
	"fmt"

	"github.com/distribution/reference"
)

// Parse parses s as an OCI reference that names a tag, a digest or both. A
// short name is normalized as Docker does: "ubuntu:24.04" is
// "docker.io/library/ubuntu:24.04". The result's String is the normalized
// reference. A reference with neither a tag nor a digest is refused: an
// import of whatever "latest" is at pull time could not be repeated.
func Parse(s string) (reference.Named, error) {
	ref, err := reference.ParseNormalizedNamed(s)
	if err != nil {
		return nil, fmt.Errorf("not an OCI reference: %w", err)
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
