// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package console

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gorilla/websocket"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// pair is a web socket, seen from who opened it and from who accepted it.
func pair(t *testing.T) (dialed, accepted *Conn) {
	t.Helper()
	got := make(chan *Conn, 1)
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := Accept(w, r)
		if err != nil {
			t.Error(err)
		}
		got <- c
	}))
	t.Cleanup(s.Close)
	d, err := Dial(t.Context(), &rest.Config{Host: s.URL}, s.URL)
	if err != nil {
		t.Fatal(err)
	}
	a := <-got
	t.Cleanup(func() { d.Close(nil); a.Close(nil) })
	return d, a
}

// guest is the VM's side of a session: out is what it prints, and typed what it got.
type guest struct {
	out    chan []byte
	end    chan error
	typed  chan []byte
	closed atomic.Bool
}

func newGuest() *guest {
	return &guest{out: make(chan []byte), end: make(chan error, 1), typed: make(chan []byte, 100)}
}

func (g *guest) Read() ([]byte, error) {
	select {
	case b := <-g.out:
		return b, nil
	case err := <-g.end:
		return nil, err
	}
}
func (g *guest) Write(b []byte) error { g.typed <- b; return nil }
func (g *guest) Close(*End)           { g.closed.Store(true) }

// relay runs Relay between the user's web socket and g, and returns the user's end of it.
func relay(t *testing.T, ctx context.Context, g *guest, judge func(context.Context, *End) *End) (user *Conn, ended <-chan *End) {
	t.Helper()
	user, server := pair(t)
	done := make(chan *End, 1)
	go func() { done <- Relay(ctx, server, g, 20*time.Millisecond, judge) }()
	return user, done
}

func within[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	select {
	case v := <-c:
		return v
	case <-time.After(10 * time.Second):
		t.Fatal("no " + what)
		panic("unreachable")
	}
}

// The bytes go through as they are, in both directions, whatever they are.
func TestRelayRawBytes(t *testing.T) {
	g := newGuest()
	user, ended := relay(t, t.Context(), g, nil)
	raw := make([]byte, 256)
	for i := range raw {
		raw[i] = byte(i)
	}
	if err := user.Write(raw); err != nil {
		t.Fatal(err)
	}
	if got := within(t, g.typed, "input"); !bytes.Equal(got, raw) {
		t.Errorf("the VM got %x", got)
	}
	g.out <- raw
	if got, err := user.Read(); err != nil || !bytes.Equal(got, raw) {
		t.Errorf("the user got %x, %v", got, err)
	}
	user.Close(nil)
	if end := within(t, ended, "end"); end != nil {
		t.Errorf("the user left, and the session ended with %v", end)
	}
	if !g.closed.Load() {
		t.Error("the VM's side was not closed")
	}
}

// What the user typed last arrives, also when they leave with something of the VM unread.
func TestCloseKeepsWhatWasTyped(t *testing.T) {
	user, server := pair(t)
	if err := server.Write([]byte("unread")); err != nil {
		t.Fatal(err)
	}
	// More than the server's side takes while it does not read, so the rest waits here.
	if err := errors.Join(server.ws.NetConn().(*net.TCPConn).SetReadBuffer(32<<10), user.ws.NetConn().(*net.TCPConn).SetWriteBuffer(400<<10)); err != nil {
		t.Fatal(err)
	}
	typed := make([]byte, 200<<10)
	if err := user.Write(typed); err != nil {
		t.Fatal(err)
	}
	const slow = 50 * time.Millisecond
	got := make(chan int, 1)
	time.AfterFunc(slow, func() {
		n := 0
		for {
			b, err := server.Read()
			if err != nil {
				got <- n
				return
			}
			n += len(b)
		}
	})
	time.AfterFunc(slow, func() {
		for err := error(nil); err == nil; _, err = user.Read() {
		}
	})
	user.Close(nil)
	if n := within(t, got, "end"); n != len(typed) {
		t.Errorf("%d of %d bytes arrived", n, len(typed))
	}
}

// The user learns why a session ended, after what was printed before, also while they type.
func TestRelayTellsTheEnd(t *testing.T) {
	for range 20 {
		g := newGuest()
		user, ended := relay(t, t.Context(), g, nil)
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				default:
					if user.Write([]byte("typing")) != nil {
						return
					}
				}
			}
		}()
		go func() {
			for range g.typed { //nolint:revive // it only takes the input
			}
		}()
		g.out <- []byte("last words")
		g.end <- Ended(runtimev1alpha1.ConsoleTakenOver, "another session has the console now")
		b, err := user.Read()
		if err != nil || string(b) != "last words" {
			t.Fatalf("read %q, %v", b, err)
		}
		_, err = user.Read()
		close(stop)
		var end *End
		if !errors.As(err, &end) || end.Reason != runtimev1alpha1.ConsoleTakenOver || end.Message != "another session has the console now" {
			t.Fatalf("the user was told %v", err)
		}
		_ = within(t, ended, "end")
	}
}

// A user who does not read loses output, and the VM goes on: its side is read all the time.
func TestRelayNeverHoldsUpTheVM(t *testing.T) {
	g := newGuest()
	user, ended := relay(t, t.Context(), g, nil)
	screen := bytes.Repeat([]byte("x"), 32<<10)
	for i := range 2000 { // 64 MiB, more than all buffers on the way
		select {
		case g.out <- screen:
		case <-time.After(5 * time.Second):
			t.Fatalf("the VM was held up after %d KiB", i*32)
		}
	}
	g.end <- Ended(runtimev1alpha1.ConsoleMoved, "over")
	if end := within(t, ended, "end while the user does not read"); end.Reason != runtimev1alpha1.ConsoleMoved {
		t.Errorf("ended with %v", end)
	}
	user.Close(nil)
}

// Input that the VM does not take is held back at the user, and collected nowhere. Meanwhile
// the session is not taken for a dead one, and output goes on.
func TestRelayHoldsBackInput(t *testing.T) {
	b, s := beatEvery, silence
	beatEvery, silence = 50*time.Millisecond, 300*time.Millisecond
	t.Cleanup(func() { beatEvery, silence = b, s })
	g := newGuest()
	g.typed = make(chan []byte)
	user, ended := relay(t, t.Context(), g, nil)
	const paste = 64 << 20
	var sent atomic.Int64
	go func() {
		for sent.Load() < paste && user.Write(make([]byte, 32<<10)) == nil {
			sent.Add(32 << 10)
		}
	}()
	read := make(chan string, 100)
	go func() {
		for {
			b, err := user.Read()
			if err != nil {
				return
			}
			read <- string(b)
		}
	}()
	time.Sleep(4 * silence)
	if n := sent.Load(); n > 1<<20 {
		t.Fatalf("%d KiB of input were taken, and the VM read none", n>>10)
	}
	select {
	case end := <-ended:
		t.Fatalf("a slow input ended the session: %v", end)
	case g.out <- []byte("output"):
	}
	if got := within(t, read, "output"); got != "output" {
		t.Errorf("read %q", got)
	}
	before := sent.Load()
	for range 1000 { // it goes on once the VM takes input
		_ = within(t, g.typed, "input")
	}
	if sent.Load() == before {
		t.Error("the user is still held back")
	}
	go func() {
		for range g.typed { //nolint:revive // it only takes the input
		}
	}()
}

// The records say what an end means, and end a session whose VM's side says nothing.
func TestRelayJudge(t *testing.T) {
	moved := Ended(runtimev1alpha1.ConsoleMoved, "over")
	t.Run("the reason of an end", func(t *testing.T) {
		g := newGuest()
		_, ended := relay(t, t.Context(), g, func(_ context.Context, end *End) *End {
			if end != nil {
				return moved
			}
			return nil
		})
		g.end <- errors.New("broken pipe")
		if end := within(t, ended, "end"); end != moved {
			t.Errorf("ended with %v", end)
		}
	})
	t.Run("an end of its own", func(t *testing.T) {
		var over atomic.Bool
		_, ended := relay(t, t.Context(), newGuest(), func(_ context.Context, end *End) *End {
			if over.Load() {
				return moved
			}
			return nil
		})
		select {
		case end := <-ended:
			t.Fatalf("ended with %v before anything was over", end)
		case <-time.After(200 * time.Millisecond):
		}
		over.Store(true)
		if end := within(t, ended, "end"); end != moved {
			t.Errorf("ended with %v", end)
		}
	})
}

// A connection that breaks is an end of its own, and nothing that the user or the VM did.
func TestReadBroken(t *testing.T) {
	d, a := pair(t)
	_ = a.ws.UnderlyingConn().Close()
	_, err := d.Read()
	var end *End
	if !errors.As(err, &end) || end.Reason != runtimev1alpha1.ConsoleUnreachable {
		t.Errorf("read %v", err)
	}
	d, a = pair(t)
	a.Close(nil)
	if _, err := d.Read(); !errors.Is(err, io.EOF) {
		t.Errorf("the other side left, and Read said %v", err)
	}
}

// A peer going away or leaving the status out may have interrupted a
// session that the client should open again.
func TestCloseStatus(t *testing.T) {
	for _, code := range []int{websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.CloseNoStatusReceived} {
		d, a := pair(t)
		frame := websocket.FormatCloseMessage(code, "")
		if err := a.ws.WriteControl(websocket.CloseMessage, frame, time.Now().Add(lastWords)); err != nil {
			t.Fatal(err)
		}
		_, err := d.Read()
		if !errors.Is(err, io.EOF) || errors.Is(err, ErrNormalClose) != (code == websocket.CloseNormalClosure) {
			t.Errorf("close status %d gave %v", code, err)
		}
		_, _ = a.Read() // the peer's answer
	}
}

// Who ends a session with a reason waits a moment until the other side has read it: closed at
// once, the connection may be reset before that.
func TestCloseWaitsForTheAnswer(t *testing.T) {
	d, a := pair(t)
	go func() { _, _ = a.Read() }()
	closed := make(chan struct{})
	go func() { a.Close(Ended(runtimev1alpha1.ConsoleTakenOver, "another one")); close(closed) }()
	select {
	case <-closed:
		t.Fatal("closed before the other side has read why")
	case <-time.After(200 * time.Millisecond):
	}
	_, err := d.Read()
	var end *End
	if !errors.As(err, &end) || end.Reason != runtimev1alpha1.ConsoleTakenOver {
		t.Errorf("read %v", err)
	}
	_ = within(t, closed, "end of Close")
}

// The word of the reason survives, whatever the sentence, and no rune is cut in two.
func TestCloseFrame(t *testing.T) {
	d, a := pair(t)
	go a.Close(Ended(runtimev1alpha1.ConsoleTakenOver, "%s", strings.Repeat("ü€", 100)))
	_, err := d.Read()
	var end *End
	if !errors.As(err, &end) || end.Reason != runtimev1alpha1.ConsoleTakenOver || !utf8.ValidString(end.Message) || len(end.Message) < 80 {
		t.Errorf("read %v", err)
	}
}

// Who refuses a session is heard by who asked for it, with the reason.
func TestRefusal(t *testing.T) {
	for _, reason := range []runtimev1alpha1.ConsoleReason{runtimev1alpha1.ConsoleNotRunning, runtimev1alpha1.ConsoleMoved,
		runtimev1alpha1.ConsoleTakenOver, runtimev1alpha1.ConsoleDeleted, runtimev1alpha1.ConsoleUnreachable, runtimev1alpha1.ConsoleUnsupported} {
		s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			WriteRefusal(w, Ended(reason, "%s", strings.Repeat("why €", 500)))
		}))
		_, err := Dial(t.Context(), &rest.Config{Host: s.URL}, s.URL)
		s.Close()
		var end *End
		if got := Below("host", err); !errors.As(got, &end) || end.Reason != reason || !strings.HasPrefix(end.Message, "why") {
			t.Errorf("%s arrived as %v", reason, got)
		}
	}
}

// What a server below says for itself, and where it is, is not for the user.
func TestBelow(t *testing.T) {
	_, err := Dial(t.Context(), &rest.Config{}, "http://127.0.0.1:1/console")
	if err == nil {
		t.Fatal("something answers at port 1")
	}
	for name, err := range map[string]error{
		"nobody answers":  err,
		"it refuses us":   apierrors.NewUnauthorized("10.0.0.7 does not know you"),
		"it has an error": apierrors.NewInternalError(errors.New("etcd at 10.0.0.7 is away")),
	} {
		var end *End
		if got := Below("cell", err); !errors.As(got, &end) || end.Reason != runtimev1alpha1.ConsoleUnreachable ||
			!strings.Contains(end.Message, "the cell") || strings.Contains(end.Message, "10.0.0.7") || strings.Contains(end.Message, "127.0.0.1") {
			t.Errorf("%s: %v", name, got)
		} else if !errors.Is(end, err) {
			t.Errorf("%s: the log does not get the cause", name)
		}
	}
	if err := Below("cell", TooMany()); !apierrors.IsTooManyRequests(err) || !strings.Contains(err.Error(), "too many consoles") {
		t.Errorf("the limit of a cell arrived as %v", err)
	}
}
