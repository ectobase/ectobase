// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package providercell_test

import (
	"flag"
	"io"
	"os"
	"path/filepath"

	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/cellpki"
	"github.com/ectobase/ectobase/pkg/providercell"
)

func newCA(t *testing.T, file string) *cellpki.CA {
	t.Helper()
	ca, err := cellpki.NewCA("cell", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(file, ca.PEM, 0o600); err != nil {
		t.Fatal(err)
	}
	return ca
}

// TestCellCAs: a statement signed with the certificate the installer issues is
// taken for its own cell alone, and a replaced CA counts without a restart.
func TestCellCAs(t *testing.T) {
	a, b := filepath.Join(t.TempDir(), "a.crt"), filepath.Join(t.TempDir(), "b.crt")
	caA := newCA(t, a)
	newCA(t, b)
	var cas providercell.CAs
	fs := flag.NewFlagSet("provider", flag.ContinueOnError)
	fs.Var(&cas, "cell-ca", "")
	if err := fs.Parse([]string{"--cell-ca", "uid-a=" + a, "--cell-ca", "uid-b=" + b}); err != nil {
		t.Fatal(err)
	}
	if err := cas.Check(); err != nil {
		t.Fatal(err)
	}

	crt, key, err := caA.VolumePlugin("host-1")
	if err != nil {
		t.Fatal(err)
	}
	signer, err := statement.NewSigner(crt, key)
	if err != nil {
		t.Fatal(err)
	}
	st := &corev1alpha1.ReleaseStatement{VolumeId: "v", AttachmentId: "a", Epoch: 1, BindingRevision: 1, BootId: "boot",
		Host: &corev1alpha1.HostIncarnation{Name: "host-1", Uid: "u"}, Outcome: corev1alpha1.ReleaseOutcome_RELEASE_OUTCOME_NEVER_STAGED, Settled: true}
	signed, err := signer.Sign(st)
	if err != nil {
		t.Fatal(err)
	}
	verify := func(uid string) error {
		roots, err := cas.Roots(types.UID(uid))
		if err != nil {
			return err
		}
		_, err = statement.Verify(signed, roots, time.Now(), statement.Holder{VolumeID: "v", AttachmentID: "a", Epoch: 1, BindingRevision: 1, HostName: "host-1", HostUID: "u"})
		return err
	}
	if err := verify("uid-a"); err != nil {
		t.Errorf("its own cell: %v", err)
	}
	if verify("uid-b") == nil {
		t.Error("another cell's CA verified the statement")
	}
	if verify("uid-c") == nil {
		t.Error("a cell without a CA verified the statement")
	}
	newCA(t, a)
	if verify("uid-a") == nil {
		t.Error("the replaced CA still verifies")
	}
}

func TestCellCAsRefused(t *testing.T) {
	good, empty := filepath.Join(t.TempDir(), "ca.crt"), filepath.Join(t.TempDir(), "empty")
	newCA(t, good)
	if err := os.WriteFile(empty, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for name, args := range map[string][]string{
		"no file":        {"uid"},
		"no uid":         {"=" + good},
		"twice":          {"uid=" + good, "uid=" + good},
		"a missing file": {"uid=" + good + ".gone"},
		"an empty file":  {"uid=" + empty},
		"one CA for two": {"uid-a=" + good, "uid-b=" + good},
	} {
		var cas providercell.CAs
		fs := flag.NewFlagSet("provider", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		fs.Var(&cas, "cell-ca", "")
		var all []string
		for _, a := range args {
			all = append(all, "--cell-ca", a)
		}
		if err := fs.Parse(all); err == nil && cas.Check() == nil {
			t.Errorf("%s was taken", name)
		}
	}
}
