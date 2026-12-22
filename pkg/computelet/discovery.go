// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
)

// DefaultPluginDir is the directory of the host's plugin sockets.
const DefaultPluginDir = "/run/ectobase/plugins"

// pluginSockets are the host's plugin sockets: those given
// (Options.Plugins) and those the plugin directory holds, scanned every
// beat. A socket says itself what it serves (Identity GetInfo).
type pluginSockets struct {
	dir   string
	given []*pluginSocket
	found map[string]*pluginSocket // by endpoint
}

func newPluginSockets(dir string, given []PluginEndpoint) *pluginSockets {
	s := &pluginSockets{dir: dir, found: map[string]*pluginSocket{}}
	for _, ep := range given {
		s.given = append(s.given, &pluginSocket{endpoint: ep.Endpoint, conn: ep.Conn})
	}
	return s
}

// scan returns the host's plugin sockets now, sorted by endpoint, dialing
// each one new in the directory and retiring each one gone from it. A
// directory that does not exist holds none; one that cannot be read, or a
// socket that cannot be dialed, is an error beside the sockets known.
func (s *pluginSockets) scan() ([]*pluginSocket, error) {
	var errs []error
	if s.dir != "" {
		present, err := listSockets(s.dir)
		if err != nil {
			errs = append(errs, err)
		} else {
			for ep, sock := range s.found {
				if !slices.Contains(present, ep) {
					sock.retire()
					delete(s.found, ep)
				}
			}
			for _, ep := range present {
				if s.found[ep] != nil {
					continue
				}
				sock, err := dialPlugin(ep)
				if err != nil {
					errs = append(errs, err)
					continue
				}
				s.found[ep] = sock
			}
		}
	}
	all := append(slices.Clone(s.given), slices.Collect(maps.Values(s.found))...)
	slices.SortFunc(all, func(a, b *pluginSocket) int { return strings.Compare(a.endpoint, b.endpoint) })
	return all, errors.Join(errs...)
}

// listSockets are the endpoints of the unix sockets in dir.
func listSockets(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("reading the plugin directory: %w", err)
	}
	var out []string
	for _, e := range entries {
		if e.Type()&fs.ModeSocket != 0 {
			out = append(out, (&url.URL{Scheme: "unix", Path: filepath.Join(dir, e.Name())}).String())
		}
	}
	return out, nil
}

// pluginSocket is one plugin socket: its connection, and what its Identity
// last answered.
type pluginSocket struct {
	endpoint string
	conn     grpc.ClientConnInterface
	// close closes a connection the computelet dialed; nil for a given one.
	close func() error

	mu sync.Mutex
	// info is the last answer that passed the contract check: what the
	// plugin supports, kept while it fails its check. fresh says it is of
	// the process connected now: a lost connection clears it, and it is
	// read again before anything relies on it. lost counts the losses, so
	// an answer that crossed one is not taken for fresh.
	info  *identityv1alpha1.GetInfoResponse
	fresh bool
	lost  int
	// calls are the calls in flight; a retired socket (gone from the
	// directory) takes no new one, and is closed after the last.
	calls   int
	retired bool
}

// dialPlugin connects to the plugin at endpoint. A plugin that comes back is
// reached within seconds, not gRPC's default two minutes.
func dialPlugin(endpoint string) (*pluginSocket, error) {
	s := &pluginSocket{endpoint: endpoint}
	retry := backoff.DefaultConfig
	retry.MaxDelay = 2 * time.Second
	conn, err := socket.Dial(endpoint, grpc.WithStatsHandler(connWatch{s}),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: retry, MinConnectTimeout: 5 * time.Second}))
	if err != nil {
		return nil, fmt.Errorf("dialing plugin socket %s: %w", endpoint, err)
	}
	s.conn, s.close = conn, conn.Close
	return s, nil
}

// connWatch tells a plugin socket when its connection ends.
type connWatch struct{ s *pluginSocket }

func (connWatch) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context   { return ctx }
func (connWatch) HandleRPC(context.Context, stats.RPCStats)                         {}
func (connWatch) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (w connWatch) HandleConn(_ context.Context, e stats.ConnStats) {
	if _, ok := e.(*stats.ConnEnd); ok {
		w.s.drop()
	}
}

// drop forgets that the last answer is of the process connected now.
func (s *pluginSocket) drop() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fresh = false
	s.lost++
}

// retire closes the socket once no call is in flight on it.
func (s *pluginSocket) retire() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.retired = true
	s.closeIdle()
}

// closeIdle closes a retired socket without calls. The caller holds s.mu.
func (s *pluginSocket) closeIdle() {
	if s.retired && s.calls == 0 && s.close != nil {
		// Not under s.mu: closing ends the connection, which drop records.
		go func(c func() error) { _ = c() }(s.close)
		s.close = nil
	}
}

// begin admits a call to plugin name on the socket: the process connected
// now must be that plugin, whatever the last beat found, or nothing is
// called. The caller calls the returned function when the call ended.
func (s *pluginSocket) begin(ctx context.Context, name string) (func(), error) {
	s.mu.Lock()
	if s.retired {
		s.mu.Unlock()
		return nil, status.Errorf(codes.Unavailable, "plugin %s: its socket %s is gone", name, s.endpoint)
	}
	s.calls++
	s.mu.Unlock()
	end := func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.calls--
		s.closeIdle()
	}
	info, err := s.identify(ctx, "")
	if err != nil {
		end()
		return nil, status.Errorf(codes.Unavailable, "plugin %s: socket %s does not say who serves it: %v", name, s.endpoint, err)
	}
	if got := info.GetProvider(); got != name {
		end()
		return nil, status.Errorf(codes.Unavailable, "plugin %s: socket %s is served by %s now", name, s.endpoint, got)
	}
	return end, nil
}

// Invoke calls the socket. An endpoint that is not available may be another
// process next time.
func (s *pluginSocket) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	err := s.conn.Invoke(ctx, method, args, reply, opts...)
	if status.Code(err) == codes.Unavailable {
		s.drop()
	}
	return err
}

func (s *pluginSocket) NewStream(ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	return s.conn.NewStream(ctx, desc, method, opts...)
}

// identify returns the identity of the process connected now: the last
// answer while it is fresh and, when instance is given (a Probe's), of that
// process; else GetInfo's answer, which it keeps.
func (s *pluginSocket) identify(ctx context.Context, instance string) (*identityv1alpha1.GetInfoResponse, error) {
	s.mu.Lock()
	info, fresh, lost := s.info, s.fresh, s.lost
	s.mu.Unlock()
	if fresh && (instance == "" || info.GetInstanceId() == instance) {
		return info, nil
	}
	return s.readInfo(ctx, lost)
}

// readInfo reads and checks GetInfo, and keeps an answer that passes. One
// of another plugin that fails ends what was known of the one before.
func (s *pluginSocket) readInfo(ctx context.Context, lost int) (*identityv1alpha1.GetInfoResponse, error) {
	info, err := identityv1alpha1.NewIdentityClient(s).GetInfo(ctx, &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		return nil, fmt.Errorf("getting info: %w", err)
	}
	err = checkPluginInfo(info)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err != nil {
		s.fresh = false
		if info.GetProvider() != s.info.GetProvider() {
			s.info = nil
		}
		return nil, err
	}
	s.info, s.fresh = proto.CloneOf(info), s.lost == lost
	return s.info, nil
}

// checkPluginInfo is CheckInfo for an endpoint that serves either plugin.
func checkPluginInfo(info *identityv1alpha1.GetInfoResponse) error {
	service := networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName
	if serves(info, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName) {
		service = volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName
	}
	if err := CheckInfo(info, service); err != nil {
		return err
	}
	if info.GetProvider() == "" {
		return errors.New("its Identity names no provider")
	}
	return nil
}

func serves(info *identityv1alpha1.GetInfoResponse, service string) bool {
	return slices.Contains(info.GetServices(), service)
}

// check probes the socket, and reads its GetInfo unless the cached one is
// of the process that answered the probe. One that reports no instance_id
// is read every time.
func (s *pluginSocket) check(ctx context.Context) PluginProbe {
	p := PluginProbe{Endpoint: s.endpoint}
	probe, err := identityv1alpha1.NewIdentityClient(s).Probe(ctx, &identityv1alpha1.ProbeRequest{})
	if err != nil {
		err = fmt.Errorf("probing: %w", err)
	} else {
		s.mu.Lock()
		if probe.GetInstanceId() == "" {
			s.fresh = false
		}
		s.mu.Unlock()
		if _, err = s.identify(ctx, probe.GetInstanceId()); err == nil && !probe.GetReady() {
			err = errors.New("the endpoint reports it is not ready")
		}
	}
	p.Err = err
	s.mu.Lock()
	defer s.mu.Unlock()
	p.Info = s.info
	return p
}
