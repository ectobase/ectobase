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
		{in: "registry.example.com/Disks/Ubuntu:1", wantErr: "not an OCI reference"},
		{in: "", wantErr: "not an OCI reference"},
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
