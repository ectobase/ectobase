// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"sync"

	"github.com/onsi/gomega"

	"github.com/ectobase/ectobase/eri/fake"
)

// Program stands in for a Ginkgo suite in a program: it holds the cleanups
// registered with DeferCleanup, and turns failures into errors.
type Program struct {
	fatal func(error)

	mu       sync.Mutex
	cleanups []func() error
}

// failure is what Fail panics with, so that Do and GinkgoRecover tell a
// failed expectation from a bug.
type failure struct{ message string }

func (f failure) Error() string { return f.message }

// Install makes this package's functions, and Gomega's failures, those of a
// program. out gets what a suite writes to GinkgoWriter; fatal is told a
// failure in a background goroutine, which nothing else can report. Both are
// the whole process's, so a process calls Install once, before it uses
// testenv, and is no Ginkgo suite.
func Install(out io.Writer, fatal func(error)) *Program {
	p := &Program{fatal: fatal}
	DeferCleanup = p.deferCleanup
	Fail = func(message string, _ ...int) { panic(failure{message}) }
	GinkgoHelper = func() {}
	// recover works only in the deferred function itself.
	GinkgoRecover = func() {
		if r := recover(); r != nil {
			p.fatal(recovered(r))
		}
	}
	GinkgoT = func() fake.TB { return programTB{p} }
	GinkgoWriter = out
	gomega.RegisterFailHandler(func(message string, _ ...int) { panic(failure{message}) })
	return p
}

// Do runs f and returns a failure in it as an error. A panic that is no
// failure is a bug and goes on.
func (p *Program) Do(f func()) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if _, ok := r.(failure); !ok {
				panic(r)
			}
			err = recovered(r)
		}
	}()
	f()
	return nil
}

// Cleanup runs the registered cleanups, the last one first, those that a
// cleanup registers included, and returns their errors.
func (p *Program) Cleanup() error {
	var errs []error
	for {
		p.mu.Lock()
		if len(p.cleanups) == 0 {
			p.mu.Unlock()
			return errors.Join(errs...)
		}
		last := len(p.cleanups) - 1
		f := p.cleanups[last]
		p.cleanups = slices.Delete(p.cleanups, last, last+1)
		p.mu.Unlock()
		if err := p.Do(func() {
			if err := f(); err != nil {
				errs = append(errs, err)
			}
		}); err != nil {
			errs = append(errs, err)
		}
	}
}

// deferCleanup takes what Ginkgo's DeferCleanup takes of a function: its
// arguments follow it, a leading context.Context is supplied unless it is
// among them, and an error as its last result is reported.
func (p *Program) deferCleanup(args ...any) {
	f := reflect.ValueOf(args[0])
	t := f.Type()
	in := make([]reflect.Value, 0, t.NumIn())
	if t.NumIn() == len(args) && t.In(0) == reflect.TypeFor[context.Context]() {
		in = append(in, reflect.ValueOf(context.Background()))
	}
	for _, a := range args[1:] {
		in = append(in, reflect.ValueOf(a))
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.cleanups = append(p.cleanups, func() error {
		out := f.Call(in)
		if len(out) == 0 {
			return nil
		}
		err, _ := out[len(out)-1].Interface().(error)
		return err
	})
}

func recovered(r any) error {
	if f, ok := r.(failure); ok {
		return f
	}
	return fmt.Errorf("panic: %v", r)
}

// programTB is the fake.TB of a Program.
type programTB struct{ p *Program }

func (programTB) Helper()                           {}
func (t programTB) Cleanup(f func())                { t.p.deferCleanup(f) }
func (programTB) Fatalf(format string, args ...any) { panic(failure{fmt.Sprintf(format, args...)}) }
