// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"bytes"
	"context"
	"crypto/x509"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/cabundle"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/internal/trust"
)

// hostTrust is what a host knows the other hosts by in a live migration: its copy of the
// cell's trust bundle, which follows the cell's as a mounted ConfigMap does, and the CA of
// its own certificate.
type hostTrust struct {
	cell func() map[string]string
	ca   []byte
	// all has what the hosts of all cells were prepared with, by endpoint.
	all *preparedTrust

	mu   sync.Mutex
	copy map[string]string
	held bool
}

// follow keeps the copy, and tells its number to the runtime, until ctx ends.
func (t *hostTrust) follow(ctx context.Context, tell func(int64)) {
	for {
		t.mu.Lock()
		if !t.held {
			t.copy = maps.Clone(t.cell())
		}
		number, _ := strconv.ParseInt(t.copy[trust.KeyNumber], 10, 64) // 0: none yet
		t.mu.Unlock()
		tell(number)
		select {
		case <-ctx.Done():
			return
		case <-time.After(200 * time.Millisecond):
		}
	}
}

// hold keeps the copy as it is, or lets it follow the cell's again.
func (t *hostTrust) hold(on bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.held = on
}

// use has the host show a certificate of ca from now on.
func (t *hostTrust) use(ca []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.ca = ca
}

// addCA gives the cell a second CA beside the one that it has.
func (c *simulatedCell) addCA() {
	c.newCA = testenv.NewCA("new-ca-of-" + c.Name)
	c.env.WriteClientCA(slices.Concat(c.env.CA.PEM, c.newCA.PEM))
}

// mayUseCA says why the second CA may not sign yet. The chart refuses it for the same
// reason (cell-certificates.yaml).
func (c *simulatedCell) mayUseCA() error {
	if c.newCA == nil {
		return fmt.Errorf("the cell %q has no new CA", c.Name)
	}
	b, err := trust.Parse(c.env.TrustBundle())
	if err != nil {
		return err
	}
	for _, ca := range b.CAs {
		if bytes.Equal(ca.Cert.Raw, der(c.newCA.PEM)) && ca.Number <= b.Everywhere {
			return nil
		}
	}
	return fmt.Errorf("not every cell has the new CA of %q yet", c.Name)
}

// side is what one end of a live migration shows and what it checks the other one with.
type side struct {
	attempt string
	ca      []byte
	knows   []*x509.Certificate
}

func (t *hostTrust) side(attempt string) (side, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	knows, err := cabundle.Parse([]byte(t.copy[trust.KeyCellCAs]))
	if err != nil {
		return side{}, status.Errorf(codes.Unavailable, "the host has no CAs for live migration yet: %v", err)
	}
	return side{attempt: attempt, ca: t.ca, knows: knows}, nil
}

func (s side) accepts(o side) bool {
	return slices.ContainsFunc(s.knows, func(c *x509.Certificate) bool { return bytes.Equal(c.Raw, der(o.ca)) })
}

func der(pem []byte) []byte {
	certs, err := cabundle.Parse(pem)
	if err != nil || len(certs) == 0 {
		return nil
	}
	return certs[0].Raw
}

// preparedTrust has the side of each target by its endpoint, as it was when the target was
// prepared.
type preparedTrust struct {
	mu    sync.Mutex
	sides map[string]side
}

// handshake stands before a host's runtime. It fails a live migration as the real hosts'
// handshake would, which eri/fake does not have.
func (t *hostTrust) handshake(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
	switch req := req.(type) {
	case *machinev1alpha1.PrepareMigrationRequest:
		s, err := t.side(req.GetAttemptId())
		if err != nil {
			return nil, err
		}
		resp, err := next(ctx, req)
		if r, ok := resp.(*machinev1alpha1.PrepareMigrationResponse); ok && err == nil {
			t.all.mu.Lock()
			if was, ok := t.all.sides[r.GetEndpoint()]; !ok || was.attempt != s.attempt {
				t.all.sides[r.GetEndpoint()] = s
			}
			t.all.mu.Unlock()
		}
		return resp, err
	case *machinev1alpha1.MigrateRequest:
		s, err := t.side(req.GetAttemptId())
		if err != nil {
			return nil, err
		}
		t.all.mu.Lock()
		target, ok := t.all.sides[req.GetTargetEndpoint()]
		t.all.mu.Unlock()
		if ok && (!s.accepts(target) || !target.accepts(s)) {
			return nil, eristatus.Unsupported("%s", "the handshake of the two hosts failed: one of them does not know the CA of the other")
		}
	}
	return next(ctx, req)
}
