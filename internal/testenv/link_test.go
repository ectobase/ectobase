// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestLink: a cut fails new requests, one that waits for its answer, and one
// that streams, as a watch does; a joined link works again.
func TestLink(t *testing.T) {
	arrived, leave := make(chan struct{}, 1), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/stream":
			_, _ = w.Write([]byte("x"))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		case "/slow":
			arrived <- struct{}{}
			<-leave
		}
	}))
	defer server.Close()
	defer close(leave)
	l := &Link{}
	c := &http.Client{Transport: l.Wrap(http.DefaultTransport)}
	get := func(path string) (*http.Response, error) { return c.Get(server.URL + path) }

	stream, err := get("/stream")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(stream.Body, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	slow := make(chan error)
	go func() {
		_, err := get("/slow")
		slow <- err
	}()
	<-arrived

	l.Cut()
	if _, err := stream.Body.Read(make([]byte, 1)); !errors.Is(err, ErrCut) {
		t.Errorf("a stream under way: %v", err)
	}
	if err := stream.Body.Close(); err != nil {
		t.Error(err)
	}
	if err := <-slow; !errors.Is(err, ErrCut) {
		t.Errorf("a request under way: %v", err)
	}
	if _, err := get("/"); !errors.Is(err, ErrCut) {
		t.Errorf("a new request: %v", err)
	}

	l.Join()
	resp, err := get("/")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Error(err)
	}
	_ = resp.Body.Close()
}
