// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"io"
	"net"
	"net/url"
	"sync"

	"github.com/onsi/gomega"
	"k8s.io/client-go/rest"

	ginkgo "github.com/ectobase/ectobase/internal/harness"
)

// Proxy is the way from a program to one server. A spec cuts it, stalls it, or
// lets it through.
type Proxy struct {
	listener net.Listener
	target   string

	mu    sync.Mutex
	mode  ProxyMode
	conns map[net.Conn]bool
	// moved is closed when mode changes.
	moved chan struct{}
}

// ProxyMode is what a Proxy does with its connections.
type ProxyMode int

const (
	// Through passes everything on.
	Through ProxyMode = iota
	// Cut refuses and closes every connection.
	Cut
	// Stalled takes connections and passes nothing on.
	Stalled
)

// NewProxy returns a proxy to the server of cfg in mode, until the spec ends.
func NewProxy(cfg *rest.Config, mode ProxyMode) *Proxy {
	ginkgo.GinkgoHelper()
	return NewProxyAt("127.0.0.1:0", cfg, mode)
}

// NewProxyAt is NewProxy at an address where nobody listens yet.
func NewProxyAt(address string, cfg *rest.Config, mode ProxyMode) *Proxy {
	ginkgo.GinkgoHelper()
	u, err := url.Parse(cfg.Host)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	host := u.Host
	if host == "" {
		host = cfg.Host
	}
	l, err := net.Listen("tcp", address)
	gomega.Expect(err).NotTo(gomega.HaveOccurred())
	p := &Proxy{listener: l, target: host, mode: mode, conns: map[net.Conn]bool{}, moved: make(chan struct{})}
	go p.serve()
	ginkgo.DeferCleanup(func() {
		p.Set(Cut)
		_ = l.Close()
	})
	return p
}

// Address is where p listens.
func (p *Proxy) Address() string { return p.listener.Addr().String() }

// Config is cfg over p.
func (p *Proxy) Config(cfg *rest.Config) *rest.Config {
	c := rest.CopyConfig(cfg)
	c.Host = "https://" + p.Address()
	return c
}

// Set changes the mode, also for the connections that there are.
func (p *Proxy) Set(mode ProxyMode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.mode = mode
	close(p.moved)
	p.moved = make(chan struct{})
	if mode == Cut {
		for c := range p.conns {
			_ = c.Close()
		}
		clear(p.conns)
	}
}

// pass waits while p is stalled, and reports whether p lets through.
func (p *Proxy) pass() bool {
	for {
		p.mu.Lock()
		mode, moved := p.mode, p.moved
		p.mu.Unlock()
		if mode != Stalled {
			return mode == Through
		}
		<-moved
	}
}

func (p *Proxy) serve() {
	for {
		in, err := p.listener.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		if p.mode == Cut {
			_ = in.Close()
		} else {
			p.conns[in] = true
			go p.forward(in)
		}
		p.mu.Unlock()
	}
}

func (p *Proxy) forward(in net.Conn) {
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

func (p *Proxy) copy(to, from net.Conn) {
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
