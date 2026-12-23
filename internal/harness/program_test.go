// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package harness_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/onsi/gomega"

	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/testenv"
)

// Install is the process's, so one test covers it: this test binary is the
// plain program that Install is for.
func TestProgram(t *testing.T) {
	fatal := make(chan error, 1)
	p := harness.Install(io.Discard, func(err error) { fatal <- err })

	t.Run("cleanups run last first, with their arguments, and report errors", func(t *testing.T) {
		var got []string
		harness.DeferCleanup(func(s string) { got = append(got, s) }, "argument")
		harness.DeferCleanup(func(ctx context.Context) error {
			got = append(got, "context")
			return ctx.Err()
		})
		harness.DeferCleanup(func() { harness.DeferCleanup(func() { got = append(got, "nested") }) })
		harness.GinkgoT().Cleanup(func() { got = append(got, "tb") })
		harness.DeferCleanup(func() error { return errors.New("one") })
		harness.DeferCleanup(func() { gomega.Expect(1).To(gomega.Equal(2)) })
		err := p.Cleanup()
		if want := []string{"tb", "nested", "context", "argument"}; !slices.Equal(got, want) {
			t.Errorf("cleanups %v, want %v", got, want)
		}
		if err == nil || !strings.Contains(err.Error(), "one") || !strings.Contains(err.Error(), "to equal") {
			t.Errorf("cleanup errors: %v", err)
		}
		if err := p.Cleanup(); err != nil {
			t.Errorf("a second Cleanup: %v", err)
		}
	})

	t.Run("a failure is an error, a panic stays one", func(t *testing.T) {
		if err := p.Do(func() { gomega.Expect(errors.New("boom")).NotTo(gomega.HaveOccurred()) }); err == nil || !strings.Contains(err.Error(), "boom") {
			t.Errorf("Do returned %v", err)
		}
		defer func() {
			if r := recover(); r != "bug" {
				t.Errorf("recovered %v", r)
			}
		}()
		_ = p.Do(func() { panic("bug") })
	})

	t.Run("a failure in a goroutine is fatal", func(t *testing.T) {
		go func() {
			defer harness.GinkgoRecover()
			harness.Fail("in the background")
		}()
		if err := <-fatal; err == nil || err.Error() != "in the background" {
			t.Errorf("fatal got %v", err)
		}
	})

	t.Run("a cell starts and stops", func(t *testing.T) {
		var cell *testenv.Cell
		if err := p.Do(func() { cell = testenv.StartCell() }); err != nil {
			t.Fatal(errors.Join(err, p.Cleanup()))
		}
		if code, err := testenv.HTTPStatus(cell.AnonymousConfig(), http.MethodGet, "/readyz"); err != nil || code != http.StatusOK {
			t.Errorf("/readyz: %d, %v", code, err)
		}
		testenv.CleanupCellBinaries()
		if err := p.Cleanup(); err != nil {
			t.Error(err)
		}
		if _, err := testenv.HTTPStatus(cell.AnonymousConfig(), http.MethodGet, "/readyz"); err == nil {
			t.Error("the cell still answers")
		}
	})
}
