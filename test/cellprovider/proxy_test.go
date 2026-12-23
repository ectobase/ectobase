// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellprovider_test

import (
	"io"
	"net"
	"net/url"
	"sync"

	"k8s.io/client-go/rest"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// proxy is the way from a provider to one API server. A spec cuts it, stalls
// it, or lets it through.
type proxy struct {
	listener net.Listener
	target   string

	mu    sync.Mutex
	mode  proxyMode
	conns map[net.Conn]bool
	// moved is closed when mode changes.
	moved chan struct{}
}

type proxyMode int

const (
	through proxyMode = iota
	// cut refuses and closes every connection.
	cut
	// stalled takes connections and passes nothing on.
	stalled
)

// newProxy returns a proxy to cfg's API server in mode, until the spec ends.
func newProxy(cfg *rest.Config, mode proxyMode) *proxy {
	GinkgoHelper()
	u, err := url.Parse(cfg.Host)
	Expect(err).NotTo(HaveOccurred())
	host := u.Host
	if host == "" {
		host = cfg.Host
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	Expect(err).NotTo(HaveOccurred())
	p := &proxy{listener: l, target: host, mode: mode, conns: map[net.Conn]bool{}, moved: make(chan struct{})}
	go p.serve()
	DeferCleanup(func() {
		p.set(cut)
		_ = l.Close()
	})
	return p
}

// config is cfg over p.
func (p *proxy) config(cfg *rest.Config) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.Host = "https://" + p.listener.Addr().String()
	return c
}

func (p *proxy) set(mode proxyMode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = mode
	close(p.moved)
	p.moved = make(chan struct{})
	if mode == cut {
		for c := range p.conns {
			_ = c.Close()
		}
		clear(p.conns)
	}
}

// pass waits while p is stalled, and reports whether p lets through.
func (p *proxy) pass() bool {
	for {
		p.mu.Lock()
		mode, moved := p.mode, p.moved
		p.mu.Unlock()
		if mode != stalled {
			return mode == through
		}
		<-moved
	}
}

func (p *proxy) serve() {
	for {
		in, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.mode == cut {
			_ = in.Close()
		} else {
			p.conns[in] = true
			go p.forward(in)
		}
		p.mu.Unlock()
	}
}

func (p *proxy) forward(in net.Conn) {
	defer func() { _ = in.Close() }()
	if !p.pass() {
		return
	}
	out, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer func() { _ = out.Close() }()
	go p.copy(out, in)
	p.copy(in, out)
}

func (p *proxy) copy(to, from net.Conn) {
	defer func() { _, _ = to.Close(), from.Close() }()
	buf := make([]byte, 32<<10)
	for {
		n, err := from.Read(buf)
		if !p.pass() {
			return
		}
		if n > 0 {
			if _, err := to.Write(buf[:n]); err != nil {
				return
			}
		}
		if err == io.EOF || err != nil {
			return
		}
	}
}
