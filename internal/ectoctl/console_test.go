// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/internal/console"
)

type output struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (o *output) Write(p []byte) (int, error) { o.mu.Lock(); defer o.mu.Unlock(); return o.b.Write(p) }
func (o *output) String() string              { o.mu.Lock(); defer o.mu.Unlock(); return o.b.String() }

// has waits until o has text.
func (o *output) has(t *testing.T, text string) {
	t.Helper()
	for range 1000 {
		if strings.Contains(o.String(), text) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("%q never came:\n%s", text, o)
}

// answer is what the server does with one request for the console: it refuses it, or serves it.
type answer struct {
	refuse error
	serve  func(*console.Conn)
}

// api is an API server with a console, and one call of ectoctl.
type api struct {
	t        *testing.T
	url      string
	cell     bool
	in       *io.PipeWriter
	out, err *output
	exit     chan int

	mu      sync.Mutex
	answers []answer
	asked   []string
	at      []time.Time
}

func (a *api) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reply := func(v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	switch path := r.URL.Path; {
	case strings.HasSuffix(path, "/console"):
		a.mu.Lock()
		a.asked, a.at = append(a.asked, strings.TrimPrefix(path, "/apis/")), append(a.at, time.Now())
		next := answer{refuse: console.Ended(runtimev1alpha1.ConsoleDeleted, "nothing more was expected")}
		if len(a.answers) > 0 {
			next, a.answers = a.answers[0], a.answers[1:]
		}
		a.mu.Unlock()
		if next.refuse != nil {
			console.WriteRefusal(w, next.refuse)
			return
		}
		if c, err := console.Accept(w, r); err == nil {
			next.serve(c)
			c.Close(nil)
		}
	case path == "/apis/compute.ectobase.dev/v1alpha1" && !a.cell:
		reply(&metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: "compute.ectobase.dev/v1alpha1"})
	case path == "/apis/runtime.ectobase.dev/v1alpha1/namespaces/shop/machineinstances" && a.cell:
		if s := r.URL.Query().Get("labelSelector"); s != "runtime.ectobase.dev/machine=web" {
			a.t.Errorf("a list with the selector %q", s)
		}
		assignment := runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "web.e1"}}
		assignment.Status.Execution = &runtimev1alpha1.InstanceExecution{Epoch: 7}
		run := runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "web.e7"}}
		reply(&runtimev1alpha1.MachineInstanceList{TypeMeta: metav1.TypeMeta{Kind: "MachineInstanceList", APIVersion: "runtime.ectobase.dev/v1alpha1"}, Items: []runtimev1alpha1.MachineInstance{run, assignment}})
	default:
		http.NotFound(w, r)
	}
}

func (a *api) requests() []string { a.mu.Lock(); defer a.mu.Unlock(); return slices.Clone(a.asked) }

// start calls "ectoctl console" with args, at a server with these answers.
func start(t *testing.T, cell bool, answers []answer, args ...string) *api {
	t.Helper()
	a := &api{t: t, cell: cell, answers: answers, out: &output{}, err: &output{}, exit: make(chan int, 1)}
	s := httptest.NewServer(a)
	t.Cleanup(s.Close)
	a.url = s.URL
	config := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(config, []byte(`{"clusters":[{"name":"c","cluster":{"server":"`+s.URL+`"}}],"contexts":[{"name":"c","context":{"cluster":"c","namespace":"shop"}}],"current-context":"c"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	in, w := io.Pipe()
	a.in = w
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	raw := false
	c := &app{IO: IO{In: in, Out: a.out, Err: a.err, Terminal: true, Raw: func() (func(), error) { raw = true; return func() { raw = false }, nil }},
		poll: 20 * time.Millisecond, find: findExtension}
	go func() {
		code := c.main(ctx, append([]string{"--kubeconfig", config, "console"}, args...))
		if raw {
			t.Error("the terminal was left raw")
		}
		a.exit <- code
	}()
	return a
}

func (a *api) wantOneSession() {
	a.t.Helper()
	if got := a.requests(); len(got) != 1 {
		a.t.Errorf("want one console session, got requests %q", got)
	}
}

func (a *api) keys(s string) {
	a.t.Helper()
	if _, err := a.in.Write([]byte(s)); err != nil {
		a.t.Fatal(err)
	}
}

func (a *api) ended(code int, text ...string) {
	a.t.Helper()
	select {
	case got := <-a.exit:
		if got != code {
			a.t.Errorf("exit status %d, want %d", got, code)
		}
	case <-time.After(30 * time.Second):
		a.t.Fatalf("it did not end:\n%s", a.err)
	}
	for _, s := range text {
		if !strings.Contains(a.err.String(), s) {
			a.t.Errorf("it does not say %q:\n%s", s, a.err)
		}
	}
}

// echo is a guest that prints prompt, and then what is typed, until it reads until. Then the
// session ends with end.
func echo(prompt, until string, end *console.End) answer {
	return answer{serve: func(c *console.Conn) {
		_ = c.Write([]byte(prompt))
		got := ""
		for until == "" || !strings.Contains(got, until) {
			b, err := c.Read()
			if err != nil {
				return
			}
			got += string(b)
			_ = c.Write(b)
		}
		c.Close(end)
	}}
}

func refused(reason runtimev1alpha1.ConsoleReason, message string) answer {
	return answer{refuse: console.Ended(reason, "%s", message)}
}

func TestConsoleKeys(t *testing.T) {
	got := make(chan string, 1)
	a := start(t, false, []answer{{serve: func(c *console.Conn) {
		_ = c.Write([]byte("login: "))
		all := ""
		for {
			b, err := c.Read()
			if err != nil {
				got <- all
				return
			}
			all += string(b)
			_ = c.Write(b)
		}
	}}}, "web")
	a.out.has(t, "login: \n") // it typed a newline first
	a.keys("root\r\x03\x1b[A")
	a.out.has(t, "root\r\x03\x1b[A")
	for range 200 { // faster than they are sent
		a.keys("x")
	}
	a.keys("bye\x1dnever")
	a.ended(0, "ctrl-] leaves it", "left the console of web")
	// The guest got all that was typed before ctrl-]. Its echo of the last keys may come after
	// the session, and is not shown then.
	if s := <-got; s != "\nroot\r\x03\x1b[A"+strings.Repeat("x", 200)+"bye" {
		t.Errorf("the guest got %q", s)
	}
	if got := a.requests(); !slices.Equal(got, []string{"compute.ectobase.dev/v1alpha1/namespaces/shop/machines/web/console"}) {
		t.Errorf("requests %q", got)
	}
}

// A normal end from the server returns control to the local terminal,
// whether or not the user sends ctrl-D.
func TestConsoleClosed(t *testing.T) {
	for name, until := range map[string]string{"after logout": "\x04", "on open": "\n"} {
		t.Run(name, func(t *testing.T) {
			a := start(t, false, []answer{echo("prompt", until, nil)}, "web")
			t.Cleanup(func() { _ = a.in.Close() })
			want := "prompt\n"
			if until != "\n" {
				a.out.has(t, want)
				a.keys(until)
				want += until
			}
			a.ended(0, "the console of web is closed")
			if got := a.out.String(); got != want {
				t.Errorf("guest output %q, want %q", got, want)
			}
			a.wantOneSession()
		})
	}
}

// A shell can exit without closing the serial console. A new shell can
// take input on the same connection. Even with no shell, ctrl-] works.
func TestConsoleLogout(t *testing.T) {
	for _, prompt := range []string{"login: ", ""} {
		a := start(t, false, []answer{{serve: func(c *console.Conn) {
			for {
				b, err := c.Read()
				if err != nil {
					return
				}
				if string(b) == "\x04" {
					_ = c.Write([]byte("logout\r\n" + prompt))
				} else if err := c.Write(b); err != nil {
					return
				}
			}
		}}}, "web")
		a.out.has(t, "\n")
		a.keys("\x04")
		a.out.has(t, "logout\r\n"+prompt)
		if prompt != "" {
			a.keys("root\r")
			a.out.has(t, "login: root\r")
		}
		a.keys("\x1d")
		a.ended(0, "left the console of web")
		a.wantOneSession()
	}
}

func TestConsoleAtACell(t *testing.T) {
	between := apierrors.NewNotFound(schema.GroupResource{Group: "runtime.ectobase.dev", Resource: "machineinstances"}, "web.e7")
	a := start(t, true, []answer{{refuse: between}, echo("here", "", nil)}, "web")
	a.out.has(t, "here")
	a.keys("\x1d")
	a.ended(0)
	const run = "runtime.ectobase.dev/v1alpha1/namespaces/shop/machineinstances/web.e7/console"
	if got := a.requests(); !slices.Equal(got, []string{run, run}) {
		t.Errorf("requests %q", got)
	}
}

// The session goes on after a move, after its hour and after a break, and what was typed in
// between is neither sent later nor sent twice.
func TestConsoleOpensAgain(t *testing.T) {
	for _, reason := range []runtimev1alpha1.ConsoleReason{runtimev1alpha1.ConsoleMoved, runtimev1alpha1.ConsoleExpired, runtimev1alpha1.ConsoleUnreachable} {
		waits := make(chan struct{})
		a := start(t, false, []answer{echo("first", "one", console.Ended(reason, "the reason")),
			refused(runtimev1alpha1.ConsoleNotRunning, "the target is not promoted yet"),
			{serve: func(c *console.Conn) { <-waits; c.Close(console.Ended(reason, "at once")) }},
			echo("second", "", nil)}, "web")
		a.out.has(t, "first\n")
		a.keys("one")
		a.err.has(t, "waiting: the target is not promoted yet")
		a.err.has(t, "the console is open again")
		close(waits)
		a.out.has(t, "second")
		a.keys("two")
		a.out.has(t, "secondtwo")
		a.keys("\x1d")
		a.ended(0, "the reason. ctrl-] leaves")
	}
	a := start(t, false, []answer{refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host"), refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host"),
		refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host"), refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host"),
		refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host"), echo("up", "", nil)}, "web")
	a.err.has(t, "waiting: it waits for a host")
	a.keys("too early")
	a.out.has(t, "up\n")
	a.keys("now\x1d")
	a.ended(0)
	if s := a.out.String(); strings.Contains(s, "early") {
		t.Errorf("what was typed without a session was sent later: %q", s)
	}
	if n := strings.Count(a.err.String(), "it waits for a host"); n != 1 {
		t.Errorf("it said the same %d times", n)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if first, last := a.at[1].Sub(a.at[0]), a.at[5].Sub(a.at[4]); last < 2*first {
		t.Errorf("the pause does not grow: %s, then %s", first, last)
	}
}

// While it waits, ctrl-] leaves too.
func TestConsoleLeavesWhileItWaits(t *testing.T) {
	a := start(t, false, slices.Repeat([]answer{refused(runtimev1alpha1.ConsoleUnreachable, "the cell cannot be reached")}, 1000), "web")
	a.err.has(t, "the cell cannot be reached")
	a.keys("\x1d")
	a.ended(0)
}

func TestConsoleEndsForGood(t *testing.T) {
	forbidden := apierrors.NewForbidden(schema.GroupResource{Group: "compute.ectobase.dev", Resource: "machines/console"}, "web", errors.New("no right to create"))
	missing := apierrors.NewNotFound(schema.GroupResource{Group: "compute.ectobase.dev", Resource: "machines"}, "web")
	for name, tt := range map[string]struct {
		answers []answer
		says    string
	}{
		"taken over":           {[]answer{echo("x", "\n", console.Ended(runtimev1alpha1.ConsoleTakenOver, "another session has the console now"))}, "another session has the console now"},
		"deleted":              {[]answer{echo("x", "\n", console.Ended(runtimev1alpha1.ConsoleDeleted, "web is deleted"))}, "web is deleted"},
		"consoles are off":     {[]answer{refused(runtimev1alpha1.ConsoleUnsupported, "consoles are off in this cell")}, "consoles are off in this cell"},
		"no right":             {[]answer{{refuse: forbidden}}, "no right to create"},
		"no such VM":           {[]answer{{refuse: missing}}, "there is no Machine web in the namespace shop"},
		"no right any more":    {[]answer{echo("x", "\n", console.Ended(runtimev1alpha1.ConsoleExpired, "an hour")), {refuse: forbidden}}, "no right to create"},
		"gone when it is back": {[]answer{echo("x", "\n", console.Ended(runtimev1alpha1.ConsoleUnreachable, "broken")), {refuse: missing}}, "there is no Machine web"},
	} {
		t.Run(name, func(t *testing.T) {
			a := start(t, false, tt.answers, "web")
			a.ended(1, tt.says)
			if n := len(a.requests()); n != len(tt.answers) {
				t.Errorf("%d requests, want %d", n, len(tt.answers))
			}
		})
	}
}

// A guest that takes no input does not take ctrl-] away from the user.
func TestConsoleLeavesAStuckGuest(t *testing.T) {
	a := start(t, false, []answer{{serve: func(c *console.Conn) { _ = c.Write([]byte("hung")); time.Sleep(25 * time.Second) }}}, "web")
	a.out.has(t, "hung")
	for range 4 << 10 {
		a.keys(strings.Repeat("x", 1024))
	}
	a.keys("\x1d")
	a.ended(0, "what you type is lost")
}

// shell is a guest with a shell that knows one command, and answers after it was asked deaf
// times. It counts the commands.
type shell struct {
	mu      sync.Mutex
	deaf    int
	typed   []string
	keys    string
	command func(*console.Conn, string) bool // false: the connection breaks
}

var line = regexp.MustCompile(`^echo "ECTO""B([0-9a-f]+)"; \( (.*) \) </dev/null; echo "ECTO""E([0-9a-f]+) rc=\$\?"$`)

func (s *shell) serve(c *console.Conn) {
	got := ""
	for {
		b, err := c.Read()
		if err != nil {
			return
		}
		s.mu.Lock()
		s.keys += string(b)
		s.mu.Unlock()
		got += strings.ReplaceAll(string(b), "\x03", "")
		l, rest, ok := strings.Cut(got, "\n")
		if !ok {
			continue
		}
		got = rest
		if s.deaf > 0 {
			s.deaf--
			continue
		}
		_ = c.Write([]byte("/ # " + l + "\r\n")) // the terminal's echo
		if ready, ok := strings.CutPrefix(l, `echo "ECTO""R`); ok {
			_ = c.Write([]byte("ECTOR" + strings.TrimSuffix(ready, `"`) + "\r\n"))
		} else if m := line.FindStringSubmatch(l); m != nil {
			s.mu.Lock()
			s.typed = append(s.typed, m[2])
			s.mu.Unlock()
			_ = c.Write([]byte("ECTOB" + m[1] + "\r\n"))
			if !s.command(c, m[1]) {
				return
			}
		}
	}
}

func TestConsoleCommand(t *testing.T) {
	s := &shell{deaf: 1, command: func(c *console.Conn, nonce string) bool {
		_ = c.Write([]byte("up 3 days\r\n"))
		_ = c.Write([]byte("ECTOE" + nonce + " rc=7\r\n/ # "))
		return true
	}}
	moved := answer{serve: func(c *console.Conn) { _, _ = c.Read(); c.Close(console.Ended(runtimev1alpha1.ConsoleMoved, "moved")) }}
	a := start(t, false, []answer{refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host"), moved, {serve: s.serve}}, "web", "--", "uptime", "-p")
	a.ended(7)
	if got := a.out.String(); got != "up 3 days\n" {
		t.Errorf("it printed %q", got)
	}
	if !slices.Equal(s.typed, []string{"uptime -p"}) {
		t.Errorf("typed %q", s.typed)
	}
	if strings.Contains(a.err.String(), "error:") {
		t.Errorf("the status of the command is no error of ectoctl: %s", a.err)
	}
}

// Once the command is typed, nothing repeats it.
func TestConsoleCommandIsTypedOnce(t *testing.T) {
	s := &shell{command: func(c *console.Conn, _ string) bool {
		_ = c.Write([]byte("half of it\r\n"))
		c.Close(console.Ended(runtimev1alpha1.ConsoleUnreachable, "the connection broke"))
		return false
	}}
	a := start(t, false, []answer{{serve: s.serve}, {serve: s.serve}}, "web", "--", "reboot")
	a.ended(255, "the outcome of the command is unknown", "the connection broke", "half of it")
	if len(s.typed) != 1 || len(a.requests()) != 1 {
		t.Errorf("typed %q in %d sessions", s.typed, len(a.requests()))
	}
}

// A normal close after the command reaches the guest says nothing about
// the result. A status that arrives before the close still counts.
func TestConsoleCommandClosed(t *testing.T) {
	for name, tc := range map[string]struct {
		reply string
		want  int
	}{
		"no result":   {"", 255},
		"with result": {" rc=7\r\n", 7},
	} {
		t.Run(name, func(t *testing.T) {
			s := &shell{command: func(c *console.Conn, nonce string) bool {
				if tc.reply != "" {
					_ = c.Write([]byte("ECTOE" + nonce + tc.reply))
				}
				return false
			}}
			a := start(t, false, []answer{{serve: s.serve}}, "web", "--", "reboot")
			a.ended(tc.want)
			a.wantOneSession()
		})
	}
}

func TestConsoleCommandNotTyped(t *testing.T) {
	a := start(t, false, []answer{refused(runtimev1alpha1.ConsoleUnsupported, "consoles are off in this cell")}, "web", "--", "true")
	a.ended(254, "the command was not typed", "consoles are off in this cell")
	for _, bad := range [][]string{{}, {"web", "true"}, {"--", "true"}, {"web", "--"}, {"web", "--", "a\nb"}, {"web", "--", strings.Repeat("x", 900)}} {
		a := start(t, false, nil, bad...)
		select {
		case code := <-a.exit:
			if code != exitUsage || len(a.requests()) > 0 {
				t.Errorf("%q: exit status %d, %d requests", bad, code, len(a.requests()))
			}
		case <-time.After(5 * time.Second):
			t.Errorf("%q was taken", bad)
		}
	}
}

// A command that takes too long is interrupted, and one that never got a shell is not typed.
func TestConsoleCommandTimeout(t *testing.T) {
	try := func(answers ...answer) error {
		s := httptest.NewServer(&api{t: t, answers: answers})
		defer s.Close()
		c := &consoles{app: &app{IO: IO{Out: io.Discard, Err: io.Discard}, poll: 10 * time.Millisecond}, timeout: time.Second,
			open: func(ctx context.Context) (*console.Conn, error) {
				return console.Dial(ctx, &rest.Config{Host: s.URL}, s.URL+"/console")
			}}
		return c.run(t.Context(), "sleep 9")
	}
	s := &shell{command: func(*console.Conn, string) bool { return true }}
	var e exitStatus
	if err := try(answer{serve: s.serve}); !errors.As(err, &e) || e.code != 255 || !strings.Contains(err.Error(), "longer than 1s") {
		t.Errorf("a slow command: %v", err)
	}
	for range 100 {
		s.mu.Lock()
		keys := s.keys
		s.mu.Unlock()
		if strings.HasSuffix(keys, "\n\x03") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.HasSuffix(s.keys, "\n\x03") {
		t.Errorf("it was not interrupted: %q", s.keys)
	}
	deaf := &shell{deaf: 1000}
	if err := try(answer{serve: deaf.serve}); !errors.As(err, &e) || e.code != 254 {
		t.Errorf("a guest without a shell: %v", err)
	}
	if err := try(slices.Repeat([]answer{refused(runtimev1alpha1.ConsoleNotRunning, "it waits for a host")}, 200)...); !errors.As(err, &e) || e.code != 254 || !strings.Contains(err.Error(), "it waits for a host") {
		t.Errorf("a VM that does not run: %v", err)
	}
}

func TestTypedLinesHaveNoMarker(t *testing.T) {
	for _, line := range []string{readyLine("abc"), commandLine("true", "abc")} {
		for _, m := range []string{"ECTORabc", "ECTOBabc", "ECTOEabc"} {
			if strings.Contains(line, m) {
				t.Errorf("the typed line %q has the marker %q: its echo would end the wait", line, m)
			}
		}
	}
}

func TestResult(t *testing.T) {
	typed := commandLine("echo hi", "abc") + "\r\n"
	for _, tt := range []struct {
		name, out, body string
		status          int
		done            bool
	}{
		{"only the echo", typed, "", 0, false},
		{"begun", typed + "ECTOBabc\r\nhi\r\n", "", 0, false},
		{"done", typed + "ECTOBabc\r\nhi\r\nECTOEabc rc=0\r\n/ # ", "hi\n", 0, true},
		{"no newline before the end", "ECTOBabc\r\nxECTOEabc rc=3\r\n", "x", 3, true},
		{"the status is not complete", "ECTOBabc\r\nECTOEabc rc=1", "", 0, false},
		{"another nonce", "ECTOBzzz\r\nECTOEzzz rc=0\r\n", "", 0, false},
	} {
		body, status, done := result(tt.out, "abc")
		if done != tt.done || done && (body != tt.body || status != tt.status) {
			t.Errorf("%s: %q, %d, %v", tt.name, body, status, done)
		}
	}
}
