// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ocidisk_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/eri/eristatus"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/ocidisk/ocidisktest"
)

// A tenant names any URL as a source, e.g. an internal service's. The volume's message
// says what went wrong, never what the service answered: no status text, body, type or
// size.
func TestPublicErrorShowsNoRemoteDetail(t *testing.T) {
	const secret = "internal-service-secret-detail"
	registry.Intercept(func(w http.ResponseWriter, req *http.Request, next http.Handler) {
		if !strings.Contains(req.URL.Path, "/internal/service/manifests/") {
			next.ServeHTTP(w, req)
			return
		}
		w.Header().Set("Content-Type", "text/html")
		switch {
		case strings.HasSuffix(req.URL.Path, "/forbidden"):
			http.Error(w, `{"errors":[{"code":"DENIED","message":"`+secret+`"}]}`, http.StatusForbidden)
		case strings.HasSuffix(req.URL.Path, "/broken"):
			http.Error(w, secret, http.StatusTeapot)
		default:
			_, _ = w.Write([]byte("<html>" + secret + "</html>"))
		}
	})
	t.Cleanup(func() { registry.Intercept(nil) })
	for name, want := range map[string]string{
		"internal/service:forbidden": "the registry refused access",
		"internal/service:html":      "",
		"internal/service:broken":    "",
		"nothing/here:1":             "the registry has no such artifact",
	} {
		_, err := ocidisk.Resolve(t.Context(), registry.Host+"/"+name, "", opts())
		if err == nil {
			t.Fatalf("%s was resolved", name)
		}
		var se *ocidisk.SourceError
		failure := ocidisk.SourceFailure(err)
		if !errors.As(failure, &se) || se.Reason != "" {
			t.Errorf("%s: %v is not a source that could not be pulled", name, failure)
		}
		got := ocidisk.PublicError(failure)
		if want != "" && got != want {
			t.Errorf("%s: the message is %q, want %q", name, got, want)
		}
		for _, detail := range []string{secret, "text/html", "403", "418", "status", registry.Host} {
			if strings.Contains(got, detail) {
				t.Errorf("%s: the message %q shows %q", name, got, detail)
			}
		}
	}
}

func TestSourceFailure(t *testing.T) {
	for _, c := range []struct {
		err           error
		source        bool
		reason, shown string
	}{
		{fmt.Errorf("dial 10.0.0.7: %w", ocidisk.ErrTransport), false, "", "the registry could not be reached, or the download was cut off"},
		{fmt.Errorf("layer 1: %w", ocidisk.ErrInvalid), true, eristatus.ReasonSourceInvalid, "layer 1: " + ocidisk.ErrInvalid.Error()},
		{errors.New("10.0.0.7 says no"), true, "", "it could not be pulled"},
		{fmt.Errorf("text/html: %w", ocidisk.ErrNotDisk), true, "", "it is not an ectobase disk artifact"},
	} {
		_, err := io.ReadAll(ocidisk.SourceReader(io.MultiReader(strings.NewReader("some"), failing{c.err})))
		var se *ocidisk.SourceError
		if got := errors.As(err, &se); got != c.source || got && se.Reason != c.reason {
			t.Errorf("%v: got %#v, want a SourceError: %v, with reason %q", c.err, err, c.source, c.reason)
		}
		if got := ocidisk.PublicError(err); got != c.shown {
			t.Errorf("%v: the message is %q, want %q", c.err, got, c.shown)
		}
	}
	// The provider's own failures are told in full.
	if got := ocidisk.PublicError(errors.New("the disk is full")); got != "the disk is full" {
		t.Error(got)
	}
}

type failing struct{ err error }

func (f failing) Read([]byte) (int, error) { return 0, f.err }

func TestWriteRaw(t *testing.T) {
	raw := ocidisktest.Pattern(9<<20+512, 60)
	clear(raw[4<<20 : 8<<20])
	for name, c := range map[string]struct {
		size int64
		want string
	}{
		"exact": {int64(len(raw)), ""},
		"short": {int64(len(raw)) + 1, "its annotation says"},
		"long":  {int64(len(raw)) - 1, "longer than its annotated"},
	} {
		f, err := os.Create(filepath.Join(t.TempDir(), "disk"))
		if err != nil {
			t.Fatal(err)
		}
		err = ocidisk.WriteRaw(f, bytes.NewReader(raw), c.size)
		if cerr := f.Close(); cerr != nil {
			t.Fatal(cerr)
		}
		got, rerr := os.ReadFile(f.Name())
		if rerr != nil || int64(len(got)) > c.size {
			t.Errorf("%s: %d bytes written, more than %d (%v)", name, len(got), c.size, rerr)
		}
		if c.want == "" {
			if err != nil || !bytes.Equal(got, raw) {
				t.Errorf("%s: %v, or another content", name, err)
			}
			continue
		}
		var se *ocidisk.SourceError
		if !errors.As(err, &se) || se.Reason != eristatus.ReasonSourceInvalid || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want SOURCE_INVALID that says %q", name, err, c.want)
		}
	}
}
