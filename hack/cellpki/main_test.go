// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/x509"
	"encoding/pem"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"k8s.io/client-go/tools/clientcmd"

	"github.com/ectobase/ectobase/eri/statement"
)

// A provider's kubeconfig reaches the cell with the files beside it, under
// the names they have in its Secret, so that a renewed certificate needs no
// other kubeconfig.
func TestProviderKubeconfig(t *testing.T) {
	out, secret := t.TempDir(), t.TempDir()
	if err := run([]string{"--out", out, "--server", "https://192.0.2.1:30443", "--san", "192.0.2.1", "--provider", "volumepool/ceph-a", "--provider", "evpn.ectobase.dev"}); err != nil {
		t.Fatal(err)
	}
	for file, cn := range map[string]string{"provider-volumepool-ceph-a": "system:provider:volumepool/ceph-a", "provider-evpn.ectobase.dev": "system:provider:evpn.ectobase.dev"} {
		// docs/deployment.md's kubectl create secret --from-file=KEY=FILE.
		for key, from := range map[string]string{"kubeconfig": file + ".kubeconfig", "ca.crt": "ca.crt", "tls.crt": file + ".crt", "tls.key": file + ".key"} {
			b, err := os.ReadFile(filepath.Join(out, from))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(secret, key), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		cfg, err := clientcmd.BuildConfigFromFlags("", filepath.Join(secret, "kubeconfig"))
		if err != nil {
			t.Fatal(err)
		}
		if cfg.Host != "https://192.0.2.1:30443" || cfg.CAFile != filepath.Join(secret, "ca.crt") || cfg.CertFile != filepath.Join(secret, "tls.crt") || cfg.KeyFile != filepath.Join(secret, "tls.key") ||
			len(cfg.CAData)+len(cfg.CertData)+len(cfg.KeyData) != 0 {
			t.Errorf("%s: host %s, files %s %s %s, or data in the kubeconfig", file, cfg.Host, cfg.CAFile, cfg.CertFile, cfg.KeyFile)
		}
		b, err := os.ReadFile(cfg.CertFile)
		if err != nil {
			t.Fatal(err)
		}
		block, _ := pem.Decode(b)
		crt, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			t.Fatal(err)
		}
		if crt.Subject.CommonName != cn || !slices.Equal(crt.Subject.Organization, []string{"ectobase:cell-providers"}) {
			t.Errorf("%s is %s, want %s in ectobase:cell-providers", file, crt.Subject, cn)
		}
	}
}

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
