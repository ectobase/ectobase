// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/console"
)

const (
	// leaveKey is ctrl-], which ends a session, as in telnet and virsh.
	leaveKey = 0x1d
	// pasted is how many reads of the terminal wait for a VM that takes its input slowly.
	pasted = 64
	// stuck is after how long without any progress such a VM takes no input at all. What is
	// typed then is lost, so that ctrl-] is still heard.
	stuck = 10 * time.Second
	// commandTimeout bounds one command on a console, the wait for the guest's shell included.
	commandTimeout = 2 * time.Minute
)

func (a *app) consoleCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "console VM [-- COMMAND]",
		Short: "Open the serial console of a VM",
		Long: `Console connects your terminal with the serial console of a VM, wherever it runs. ctrl-]
leaves it. Every other key goes to the guest, ^C and ^D too. On an empty line ^D can
end the guest shell. If no prompt comes back, press Enter, or leave with ctrl-] and
connect again. When the server closes the session normally, ectoctl exits.

The session goes on at the new place when the VM moves, and waits while the VM runs
nowhere. What you type meanwhile is lost. A VM has one console: if somebody else opens
it, your session ends, and is not opened again.

With a COMMAND it runs one line in the shell that the guest has on its console, without a
login, prints what comes, and ends with the status of the command. 254 says that the
command was not typed, and 255 that it is not known how it ended. It is never typed
twice. The line may have about 800 characters.

It needs the rights get and create on machines/console. With the context of a cell it
opens the console there, without central.`,
		Example: "  ectoctl console web\n  ectoctl console web -- uptime\n  ectoctl --context cell-a console web",
		Args: func(cmd *cobra.Command, args []string) error {
			if dash := cmd.ArgsLenAtDash(); len(args) == 0 || dash < 0 && len(args) > 1 || dash >= 0 && (dash != 1 || len(args) == 1) {
				return usagef("usage: %s", cmd.UseLine())
			}
			return nil
		},
		RunE: func(cmd *cobra.Command, args []string) error {
			line := strings.Join(args[1:], " ")
			if err := checkCommand(line); err != nil {
				return usageError{err}
			}
			if line == "" && a.Raw == nil {
				return usagef("a console needs a terminal. In a script: ectoctl console %s -- COMMAND", args[0])
			}
			t, err := a.connect()
			if err != nil {
				return err
			}
			c := &consoles{app: a, vm: args[0], open: t.console(args[0]), timeout: commandTimeout}
			if line != "" {
				return c.run(cmd.Context(), line)
			}
			restore, err := a.Raw()
			if err != nil {
				return err
			}
			defer restore()
			c.raw = true
			return c.interactive(cmd.Context())
		},
	}
}

// console opens the console of the VM name: at central, or at a cell, which has no Machines.
func (t *target) console(name string) func(context.Context) (*console.Conn, error) {
	dial := func(ctx context.Context, gv schema.GroupVersion, resource, name string) (*console.Conn, error) {
		base, _, err := rest.DefaultServerUrlFor(t.config)
		if err != nil {
			return nil, err
		}
		return console.Dial(ctx, t.config, base.JoinPath("apis", gv.Group, gv.Version, "namespaces", t.ns, resource, name, "console").String())
	}
	known, atCell := false, false
	return func(ctx context.Context) (*console.Conn, error) {
		if !known {
			_, err := t.client.Discovery().ServerResourcesForGroupVersion(computev1alpha1.SchemeGroupVersion.String())
			if err != nil && !apierrors.IsNotFound(err) {
				return nil, err
			}
			known, atCell = true, err != nil
		}
		if !atCell {
			conn, err := dial(ctx, computev1alpha1.SchemeGroupVersion, "machines", name)
			if apierrors.IsNotFound(err) {
				err = final{t.missing(err, "Machine", name, atCentral)}
			}
			return conn, err
		}
		runs, err := t.client.RuntimeV1alpha1().MachineInstances(t.ns).List(ctx, metav1.ListOptions{LabelSelector: runtimev1alpha1.LabelMachine + "=" + name})
		if err != nil {
			return nil, err
		}
		if len(runs.Items) == 0 {
			return nil, final{fmt.Errorf("this cell has no VM %s in the namespace %s", name, t.ns)}
		}
		for _, r := range runs.Items {
			if e := r.Status.Execution; e != nil && e.Epoch > 0 {
				conn, err := dial(ctx, runtimev1alpha1.SchemeGroupVersion, "machineinstances", fmt.Sprintf("%s.e%d", name, e.Epoch))
				if apierrors.IsNotFound(err) { // between two runs
					break
				}
				return conn, err
			}
		}
		return nil, console.Ended(runtimev1alpha1.ConsoleNotRunning, "%s runs nowhere in this cell now", name)
	}
}

// final is an error that another attempt does not change.
type final struct{ error }

func (f final) Unwrap() error { return f.error }

// consoles are the sessions of one call, one after the other.
type consoles struct {
	*app
	vm   string
	open func(context.Context) (*console.Conn, error)
	// timeout is commandTimeout.
	timeout time.Duration

	pause time.Duration // before the next attempt
	said  string        // while it waits
	ever  bool          // there was a session
	raw   bool          // the terminal is
}

// next opens a session, and waits as long as there may be one. It gives up with ctx, and for
// what does not change by itself.
func (c *consoles) next(ctx context.Context) (*console.Conn, error) {
	for {
		conn, err := c.open(ctx)
		if err == nil {
			c.said = ""
			return conn, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		why, waits := c.waits(err)
		if !waits {
			return nil, final{why}
		}
		if c.said != why.Error() {
			c.said = why.Error()
			c.note("waiting: %s", c.said)
		}
		if err := c.rest(ctx); err != nil {
			return nil, err
		}
	}
}

// rest is the pause before another attempt. It grows until a session has lasted for a while.
func (c *consoles) rest(ctx context.Context) error {
	c.pause = min(max(2*c.pause, c.poll), 10*c.poll)
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(c.pause):
		return nil
	}
}

// waits says what err means, the end of a session or a refusal of one, and whether another
// attempt makes sense.
func (c *consoles) waits(err error) (error, bool) {
	if errors.As(err, &final{}) {
		return err, false
	}
	var end *console.End
	var status *apierrors.StatusError
	if errors.As(err, &status) {
		// A refusal has the same reasons as an end.
		end = &console.End{Reason: runtimev1alpha1.ConsoleReason(status.ErrStatus.Reason), Message: status.ErrStatus.Message}
		if apierrors.IsTooManyRequests(err) {
			return errors.New("the server has too many consoles open"), true
		}
	} else if !errors.As(err, &end) {
		// Once there was a session, such an error comes from something in between.
		return err, passing(err) || c.ever
	}
	switch end.Reason {
	case runtimev1alpha1.ConsoleMoved, runtimev1alpha1.ConsoleNotRunning, runtimev1alpha1.ConsoleUnreachable, runtimev1alpha1.ConsoleExpired:
		return errors.New(end.Message), true
	case runtimev1alpha1.ConsoleTakenOver, runtimev1alpha1.ConsoleDeleted, runtimev1alpha1.ConsoleUnsupported:
		return errors.New(end.Message), false
	}
	return err, passing(err)
}

// note is a line about the session. In a raw terminal it stands between what the guest prints.
func (c *consoles) note(format string, args ...any) {
	if !c.raw {
		c.say(format, args...)
		return
	}
	_, _ = fmt.Fprintf(c.Err, "\r\n[%s]\r\n", fmt.Sprintf(format, args...))
}

// interactive connects the terminal with the console until ctrl-] is typed, or there will be no
// session any more.
func (c *consoles) interactive(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	k := &keyboard{lost: func() { c.note("the VM takes no input now: what you type is lost") }, left: make(chan struct{})}
	c.note("the console of %s. ctrl-] leaves it", c.vm)
	go k.read(c.In)
	stop := make(chan struct{})
	defer close(stop)
	go func() {
		select {
		case <-k.left:
			cancel()
		case <-stop:
		}
	}()
	for {
		conn, err := c.next(ctx)
		if err == nil {
			if c.ever {
				c.note("%s: the console is open again", c.vm)
			}
			began := time.Now()
			err = c.session(conn, k, ctx)
			c.ever = true
			if time.Since(began) > 10*c.poll {
				c.pause = 0
			}
		}
		select {
		case <-k.left:
			c.note("left the console of %s", c.vm)
			return nil
		default:
		}
		if ctx.Err() != nil {
			return errInterrupted
		}
		if err == nil {
			c.note("the console of %s is closed", c.vm)
			return nil
		}
		why, again := c.waits(err)
		if !again {
			c.note("the console of %s is closed", c.vm)
			return fmt.Errorf("%s: %w", c.vm, why)
		}
		c.said = why.Error()
		c.note("%s. ctrl-] leaves, or this waits and opens it again", c.said)
		_ = c.rest(ctx) // with ctx, next fails too
	}
}

// session connects the terminal with conn until one side ends.
func (c *consoles) session(conn *console.Conn, k *keyboard, ctx context.Context) error {
	ended := make(chan error, 1)
	go func() {
		for {
			b, err := conn.Read()
			if err == nil {
				if _, err = c.Out.Write(b); err != nil {
					err = final{err}
				}
			}
			if err != nil {
				ended <- err
				return
			}
		}
	}()
	typed, over, sent := make(chan []byte, pasted), make(chan struct{}), make(chan struct{})
	if !c.ever {
		typed <- []byte("\n") // so that the guest shows its prompt
	}
	k.connect(typed, over)
	go func() {
		defer close(sent)
		for {
			select {
			case b := <-typed:
				if conn.Write(b) != nil {
					return // Read says why
				}
			case <-over:
				return
			case <-ctx.Done():
				for { // what was typed before ctrl-]
					select {
					case b := <-typed:
						if conn.Write(b) != nil {
							return
						}
					default:
						return
					}
				}
			}
		}
	}()
	var err error
	select {
	case err = <-ended:
	case <-ctx.Done():
		select {
		case <-sent:
		case <-time.After(time.Second):
		}
	}
	close(over)
	k.connect(nil, nil)
	conn.Close(nil)
	if errors.Is(err, console.ErrNormalClose) {
		return nil
	}
	if errors.Is(err, io.EOF) {
		err = console.Ended(runtimev1alpha1.ConsoleUnreachable, "the server closed the session")
	}
	return err
}

// keyboard passes on what is typed to the session that is open. Without one it is lost.
type keyboard struct {
	lost func()
	left chan struct{} // closed with ctrl-], or the end of the input

	mu    sync.Mutex
	typed chan<- []byte
	over  <-chan struct{}
}

func (k *keyboard) connect(typed chan<- []byte, over <-chan struct{}) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.typed, k.over = typed, over
}

func (k *keyboard) read(in io.Reader) {
	defer close(k.left)
	buf := make([]byte, 1024)
	wait := stuck
	for {
		n, err := in.Read(buf)
		b := buf[:n]
		i := bytes.IndexByte(b, leaveKey)
		if i >= 0 {
			b = b[:i]
		}
		k.mu.Lock()
		typed, over := k.typed, k.over
		k.mu.Unlock()
		if len(b) > 0 && typed != nil {
			select {
			case typed <- slices.Clone(b):
				wait = stuck
			default:
				select {
				case typed <- slices.Clone(b):
					wait = stuck
				case <-over:
				case <-time.After(wait):
					if wait > 0 {
						k.lost()
					}
					wait = 0
				}
			}
		}
		if err != nil || i >= 0 {
			return
		}
	}
}
