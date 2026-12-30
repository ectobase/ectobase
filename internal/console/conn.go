// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package console carries the serial console of a VM: the web socket between ectoctl,
// central's API server, the cell-apiserver and the computelet. Each of them passes bytes on
// and keeps nothing (docs/how-it-works/topology.md). The subresource of the two API servers is
// in the package subresource.
package console

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/rest"
	clientwebsocket "k8s.io/client-go/transport/websocket"
	"k8s.io/streaming/pkg/httpstream"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

const (
	// dialTimeout is how long it may take until a session is open, or refused.
	dialTimeout = 20 * time.Second
	// maxMessage bounds a message that is received, and chunk one that is sent. A hop
	// keeps no more of the input than one message and the kernel's buffers (bounded): while
	// the VM does not take it, the user is not read.
	maxMessage = 64 << 10
	chunk      = 32 << 10
	// lastWords is how long the other side has to take the rest, and the reason of the end.
	lastWords = time.Second
	// maxReason is what fits into a close frame, beside its status.
	maxReason = 123
)

// Who accepted a web socket gives a sign of life every beat, and who opened it takes silence
// for a broken connection: TCP alone would take many minutes to notice a dead host. The sign
// is a pong that nobody asked for, so that it also comes while a side is too busy to read, as
// with input that the VM does not take. Tests shorten both.
var (
	beatEvery = 10 * time.Second
	silence   = 30 * time.Second
)

// ErrNormalClose is the EOF from a peer that explicitly ends the session
// normally, as opposed to going away or giving no status.
var ErrNormalClose = fmt.Errorf("normal console close: %w", io.EOF)

// Side is one side of a session: a web socket, or the machine runtime. One goroutine reads it
// and one writes it, and Close ends both.
type Side interface {
	// Read returns the next bytes. When the other side leaves, errors.Is(err, io.EOF)
	// is true. Other errors are of type *End.
	Read() ([]byte, error)
	// Write blocks while the other side does not read. Its error says no reason: Read does.
	Write([]byte) error
	// Close tells the other side the end; nil: this side left.
	Close(end *End)
}

// Conn is a web socket.
type Conn struct {
	ws *websocket.Conn
	// dialed: this side opened it, and expects signs of life.
	dialed bool
	closed chan struct{}
	once   sync.Once
	// gone is closed once Read failed: the other side has heard the end, or is away.
	gone     chan struct{}
	goneOnce sync.Once
}

// bounded keeps the kernel's buffers of ws small. They grow to megabytes otherwise, at each hop,
// and what waits in them would still be typed long after the user has left.
func bounded(ws *websocket.Conn) *websocket.Conn {
	c := ws.UnderlyingConn()
	if t, ok := c.(*tls.Conn); ok {
		c = t.NetConn()
	}
	if t, ok := c.(*net.TCPConn); ok {
		_ = t.SetReadBuffer(maxMessage) // a wish: the session works without it
		_ = t.SetWriteBuffer(maxMessage)
	}
	return ws
}

// Accept takes the web socket that r asks for. If that fails, r is answered.
func Accept(w http.ResponseWriter, r *http.Request) (*Conn, error) {
	u := websocket.Upgrader{Subprotocols: []string{runtimev1alpha1.ConsoleProtocol}}
	ws, err := u.Upgrade(w, r, nil)
	if err != nil {
		return nil, err
	}
	ws.SetReadLimit(maxMessage)
	c := &Conn{ws: bounded(ws), closed: make(chan struct{}), gone: make(chan struct{})}
	go c.beat()
	return c, nil
}

// Dial opens a web socket at url, with the identity of cfg. If the other side refuses it with a
// Status, the error is an *apierrors.StatusError.
func Dial(ctx context.Context, cfg *rest.Config, url string) (*Conn, error) {
	rt, holder, err := clientwebsocket.RoundTripperFor(cfg)
	if err != nil {
		return nil, err
	}
	return dial(ctx, rt, holder, url)
}

// DialTLS is Dial with a TLS configuration, and without a proxy.
func DialTLS(ctx context.Context, cfg *tls.Config, url string) (*Conn, error) {
	rt := &clientwebsocket.RoundTripper{TLSConfig: cfg}
	return dial(ctx, rt, rt, url)
}

func dial(ctx context.Context, rt http.RoundTripper, holder clientwebsocket.ConnectionHolder, url string) (*Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, dialTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	ws, err := clientwebsocket.Negotiate(rt, holder, req, runtimev1alpha1.ConsoleProtocol)
	if err != nil {
		refused, status := (*httpstream.UpgradeFailureError)(nil), (*apierrors.StatusError)(nil)
		if errors.As(err, &refused) && errors.As(refused.Cause, &status) {
			return nil, status
		}
		return nil, err
	}
	ws.SetReadLimit(maxMessage)
	c := &Conn{ws: bounded(ws), dialed: true, closed: make(chan struct{}), gone: make(chan struct{})}
	ws.SetPongHandler(func(string) error { return ws.SetReadDeadline(time.Now().Add(silence)) })
	return c, nil
}

func (c *Conn) beat() {
	t := time.NewTicker(beatEvery)
	defer t.Stop()
	for {
		select {
		case <-c.closed:
			return
		case <-t.C:
			_ = c.ws.WriteControl(websocket.PongMessage, nil, time.Now().Add(lastWords)) // Read says what is wrong
		}
	}
}

func (c *Conn) Read() ([]byte, error) {
	if c.dialed {
		_ = c.ws.SetReadDeadline(time.Now().Add(silence)) // a call that fails here fails below
	}
	for {
		_, b, err := c.ws.ReadMessage()
		if err != nil {
			c.goneOnce.Do(func() { close(c.gone) })
		}
		if closed := (*websocket.CloseError)(nil); errors.As(err, &closed) {
			switch closed.Code {
			case websocket.CloseNormalClosure:
				return nil, ErrNormalClose
			case websocket.CloseGoingAway, websocket.CloseNoStatusReceived:
				return nil, io.EOF
			case runtimev1alpha1.ConsoleCloseCode:
				reason, message, _ := strings.Cut(closed.Text, ": ")
				return nil, &End{Reason: runtimev1alpha1.ConsoleReason(reason), Message: message}
			}
		}
		if err != nil {
			return nil, &End{Reason: runtimev1alpha1.ConsoleUnreachable, Message: "the connection broke", Cause: err}
		}
		if len(b) > 0 {
			return b, nil
		}
	}
}

func (c *Conn) Write(b []byte) error {
	for len(b) > 0 {
		n := min(len(b), chunk)
		if err := c.ws.WriteMessage(websocket.BinaryMessage, b[:n]); err != nil {
			return err
		}
		b = b[n:]
	}
	return nil
}

func (c *Conn) Close(end *End) {
	c.once.Do(func() {
		frame := websocket.FormatCloseMessage(websocket.CloseNormalClosure, "")
		if end != nil {
			frame = websocket.FormatCloseMessage(runtimev1alpha1.ConsoleCloseCode, cut(end.Error(), maxReason))
		}
		_ = c.ws.WriteControl(websocket.CloseMessage, frame, time.Now().Add(lastWords))
		// To close a connection with something unread in it resets it: the other side would miss
		// the reason, and what was written last. Its answer ends Read.
		select {
		case <-c.gone:
		case <-time.After(lastWords):
		}
		close(c.closed)
		_ = c.ws.Close()
	})
}
