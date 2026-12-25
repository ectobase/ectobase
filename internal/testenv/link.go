// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// ErrCut is the error of every request over a Link that is cut.
var ErrCut = errors.New("testenv: the connection is cut")

// Link is a connection that can be cut and joined again: the transport
// wrapper Wrap of every client that uses it. Unlike Process.Pause, a cut
// also ends what is under way, a watch included. The zero value is joined.
// Its Dial is for another fault, Stall.
type Link struct {
	mu sync.Mutex
	// up ends when the link is cut.
	up  context.Context
	cut context.CancelFunc
	// conns are the open connections of Dial.
	conns map[*linkConn]struct{}
}

// state is l.up, made at the first use. The caller holds l.mu.
func (l *Link) state() context.Context {
	if l.up == nil {
		l.up, l.cut = context.WithCancel(context.Background())
	}
	return l.up
}

// Cut fails every request from now on, and those under way.
func (l *Link) Cut() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.state()
	l.cut()
}

// Join lets requests through again.
func (l *Link) Join() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.state().Err() != nil {
		l.up = nil
	}
}

// Wrap is a rest.Config's WrapTransport.
func (l *Link) Wrap(rt http.RoundTripper) http.RoundTripper {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		l.mu.Lock()
		up := l.state()
		l.mu.Unlock()
		if up.Err() != nil {
			if r.Body != nil {
				_ = r.Body.Close()
			}
			return nil, ErrCut
		}
		ctx, cancel := context.WithCancel(r.Context())
		stop := context.AfterFunc(up, cancel)
		end := func() { stop(); cancel() }
		resp, err := rt.RoundTrip(r.WithContext(ctx))
		if err != nil {
			end()
			if up.Err() != nil {
				err = ErrCut
			}
			return nil, err
		}
		resp.Body = &linkBody{ReadCloser: resp.Body, up: up, end: end}
		return resp, nil
	})
}

// linkBody is a response's body: its reads fail once the link is cut.
type linkBody struct {
	io.ReadCloser
	up  context.Context
	end func()
}

func (b *linkBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if b.up.Err() != nil {
		return 0, ErrCut
	}
	return n, err
}

func (b *linkBody) Close() error {
	defer b.end()
	return b.ReadCloser.Close()
}

// Dial is a rest.Config's Dial, for the clients whose connections Stall is to reach.
func (l *Link) Dial(ctx context.Context, network, address string) (net.Conn, error) {
	// As client-go dials without one.
	c, err := (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext(ctx, network, address)
	if err != nil {
		return nil, err
	}
	s := &linkConn{Conn: c, link: l, closed: make(chan struct{})}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.conns == nil {
		l.conns = map[*linkConn]struct{}{}
	}
	l.conns[s] = struct{}{}
	return s, nil
}

// Stall makes the connections that there are dead without closing them, as when a machine
// between their ends dies: they take what is written, and nothing comes back. New ones
// work. It returns how many it reached.
func (l *Link) Stall() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	for c := range l.conns {
		c.dead.Store(true)
	}
	return len(l.conns)
}

// linkConn is a connection that Stall can reach.
type linkConn struct {
	net.Conn
	link   *Link
	dead   atomic.Bool
	once   sync.Once
	closed chan struct{}
}

func (c *linkConn) Read(p []byte) (int, error) {
	for {
		n, err := c.Conn.Read(p)
		if !c.dead.Load() {
			return n, err
		}
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return 0, err
		}
		if err != nil {
			// The other end closed it, and nobody hears of that.
			<-c.closed
			return 0, net.ErrClosed
		}
	}
}

func (c *linkConn) Write(p []byte) (int, error) {
	if c.dead.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

func (c *linkConn) Close() error {
	c.once.Do(func() {
		close(c.closed)
		c.link.mu.Lock()
		defer c.link.mu.Unlock()
		delete(c.link.conns, c)
	})
	return c.Conn.Close()
}
