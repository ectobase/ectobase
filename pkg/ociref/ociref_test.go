// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ociref

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	digest := "sha256:" + strings.Repeat("a", 64)
	tests := []struct {
		in                     string
		want, registry, digest string
		wantErr                string
	}{
		{in: "registry.example.com/disks/ubuntu:24.04", want: "registry.example.com/disks/ubuntu:24.04", registry: "registry.example.com"},
		{in: "registry.example.com:5000/disk@" + digest, want: "registry.example.com:5000/disk@" + digest, registry: "registry.example.com:5000", digest: digest},
		{in: "registry.example.com/disk:1@" + digest, want: "registry.example.com/disk:1@" + digest, registry: "registry.example.com", digest: digest},
		{in: "ubuntu:24.04", want: "docker.io/library/ubuntu:24.04", registry: "docker.io"},
		{in: "registry.example.com/disks/ubuntu", wantErr: "neither a tag nor a digest"},
		{in: "registry.example.com/Disks/Ubuntu:1", wantErr: `the repository name "registry.example.com/Disks/Ubuntu" is malformed: repository name (Disks/Ubuntu) must be lowercase`},
		{in: "", wantErr: "not an OCI reference: it is empty"},
		{in: "registry.example.com/disk@sha256:abc", wantErr: `the digest "sha256:abc" is malformed: invalid checksum digest length`},
		{in: "registry.example.com/disk:1@sha256:zz", wantErr: `the digest "sha256:zz" is malformed`},
		{in: "registry.example.com/disk@md5:0123456789abcdef0123456789abcdef", wantErr: `the digest "md5:0123456789abcdef0123456789abcdef" is malformed: unsupported digest algorithm`},
		{in: "registry.example.com/disk:-x", wantErr: `the tag "-x" is malformed`},
		{in: "registry.example.com/disk:" + strings.Repeat("t", 129), wantErr: "is malformed: a tag is at most 128 characters"},
		{in: "https://registry.example.com/disk:1", wantErr: `not an OCI reference: it has a scheme ("https://"); drop it`},
		{in: "registry.example.com/disk:bad tag", wantErr: `the tag "bad tag" is malformed`},
	}
	for _, tt := range tests {
		t.Run(tt.in, func(t *testing.T) {
			ref, err := Parse(tt.in)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("Parse(%q) = %v, %v; want an error containing %q", tt.in, ref, err, tt.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%q): %v", tt.in, err)
			}
			if got := ref.String(); got != tt.want {
				t.Errorf("String() = %q, want %q", got, tt.want)
			}
			if got := Registry(ref); got != tt.registry {
				t.Errorf("Registry() = %q, want %q", got, tt.registry)
			}
			if got := Digest(ref); got != tt.digest {
				t.Errorf("Digest() = %q, want %q", got, tt.digest)
			}
		})
	}
}
