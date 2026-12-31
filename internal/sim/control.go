// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/go-logr/logr"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/harness"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/internal/testenv"
	"github.com/ectobase/ectobase/pkg/computelet"
	"github.com/ectobase/ectobase/pkg/networkprovider"
	"github.com/ectobase/ectobase/pkg/volumeprovider"
)

// environment is the parts of an environment that a fault acts on.
type environment struct {
	program *harness.Program
	log     logr.Logger
	// broken ends the environment.
	broken context.CancelCauseFunc

	// mu lets one fault act at a time. It also guards the parts.
	mu      sync.Mutex
	central *central
	// links are the cells' connections to central, by cell.
	links     map[string]*testenv.Link
	hosts     map[string]*host
	providers map[string]provider
	// backends are what the simulated providers drive, by provider.
	backends map[string]backend
	// external are the providers that the caller runs.
	external  map[string]bool
	simulated map[string]*simulatedCell
	// cells are those that run, for a caller that attaches; add starts one more.
	cells []wire.Cell
	add   func(context.Context) wire.Cell
	// silences are in the order in which they began.
	silences []wire.Silence
}

var errExternal = errors.New("the caller runs it")

// provider is a simulated provider's controller. Its backend stays.
type provider interface {
	Stop()
	Restart()
}

// control answers the requests on the socket (package wire) until the
// returned func is called, which waits for those under way.
func (e *environment) control(ctx context.Context, c wire.Config, status wire.Status) (stop func(), err error) {
	lis, err := net.Listen("unix", c.ControlSocket)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(c.ControlSocket, 0o600); err != nil {
		return nil, errors.Join(err, lis.Close())
	}
	if link := wire.ControlSocket(c.Dir); link != c.ControlSocket {
		if err := os.Symlink(c.ControlSocket, link); err != nil {
			return nil, errors.Join(err, lis.Close())
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	var requests sync.WaitGroup
	requests.Go(func() {
		for {
			conn, err := lis.Accept()
			if err != nil {
				if ctx.Err() == nil {
					e.broken(fmt.Errorf("the control socket: %w", err))
				}
				return
			}
			requests.Go(func() { e.serve(ctx, conn, status) })
		}
	})
	return func() {
		cancel()
		_ = lis.Close()
		if link := wire.ControlSocket(c.Dir); link != c.ControlSocket {
			_ = os.Remove(link)
		}
		requests.Wait()
	}, nil
}

// serve answers the one request of conn. The connection of an attached
// caller stays open until the environment ends.
func (e *environment) serve(ctx context.Context, conn net.Conn, status wire.Status) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	unblock := context.AfterFunc(ctx, func() { _ = conn.SetReadDeadline(time.Now()) })
	defer unblock()
	defer func() { _ = conn.Close() }()
	r := wire.Request{}
	if err := json.NewDecoder(conn).Decode(&r); err != nil {
		return
	}
	if r.Do == wire.AttachRequest {
		e.mu.Lock()
		status.Cells = slices.Clone(e.cells)
		e.mu.Unlock()
		_ = json.NewEncoder(conn).Encode(status)
		_, _ = io.Copy(io.Discard, conn)
		return
	}
	go func() {
		// The caller gave up.
		_, _ = io.Copy(io.Discard, conn)
		cancel()
	}()
	answer := wire.Status{}
	switch r.Do {
	case wire.HostRuns:
		answer = e.runs(r.Name)
	case wire.HostDevices:
		answer = e.devices(r.Name)
	case wire.HostEphemeralDisks:
		answer = e.ephemeralDisks(r.Name)
	case wire.Holdings:
		answer.Holdings = e.holdings()
	case wire.Silences:
		e.mu.Lock()
		answer.Silences = slices.Clone(e.silences)
		e.mu.Unlock()
	default:
		if err := e.act(ctx, r); err != nil {
			answer.Error, answer.External = err.Error(), errors.Is(err, errExternal)
		} else if r.Do == wire.CellAdd {
			e.mu.Lock()
			answer.Cells = e.cells[len(e.cells)-1:]
			e.mu.Unlock()
		} else if r.Do == wire.HostMigrationGroup {
			answer.GroupLabel = computelet.GroupLabelValue(r.Group)
		}
		e.log.Info("fault", "do", r.Do, "name", r.Name, "error", answer.Error)
	}
	_ = json.NewEncoder(conn).Encode(answer)
}

// runs answers wire.HostRuns.
func (e *environment) runs(name string) wire.Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	h, ok := e.hosts[name]
	if !ok {
		return wire.Status{Error: fmt.Sprintf("no host %q", name)}
	}
	return wire.Status{Runs: h.runs.list()}
}

// ephemeralDisks answers wire.HostEphemeralDisks.
func (e *environment) ephemeralDisks(name string) wire.Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	h, ok := e.hosts[name]
	if !ok {
		return wire.Status{Error: fmt.Sprintf("no host %q", name)}
	}
	answer := wire.Status{}
	for _, d := range h.ephemeral.Disks() {
		answer.EphemeralDisks = append(answer.EphemeralDisks, wire.EphemeralDisk(d))
	}
	return answer
}

// devices answers wire.HostDevices.
func (e *environment) devices(name string) wire.Status {
	e.mu.Lock()
	defer e.mu.Unlock()
	h, ok := e.hosts[name]
	if !ok {
		return wire.Status{Error: fmt.Sprintf("no host %q", name)}
	}
	all, err := h.machines.ListMachines(context.Background(), &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		return wire.Status{Error: err.Error()}
	}
	answer := wire.Status{}
	for _, m := range all.GetMachines() {
		for _, v := range m.GetVolumes() {
			answer.Devices = append(answer.Devices, v.GetAttachmentId())
		}
		for _, i := range m.GetInterfaces() {
			answer.Devices = append(answer.Devices, i.GetAttachmentId())
		}
	}
	return answer
}

// act does what r asks. An error that it finds before it changes anything is
// the caller's. A part that fails half way ends the environment, because
// nobody can rely on it any more.
func (e *environment) act(ctx context.Context, r wire.Request) error {
	if r.Do == wire.HostStart {
		if err := e.awaitCrash(ctx, r.Name); err != nil {
			return err
		}
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if r.Do == wire.ProviderReleases {
		return e.release(ctx, r) // the backend's refusal is the answer, and breaks nothing
	}
	f, err := e.fault(ctx, r)
	if err != nil {
		return err
	}
	e.silence(r, true)
	if err := e.program.Do(f); err != nil {
		err = fmt.Errorf("%s %s: %w", r.Do, r.Name, err)
		e.broken(err)
		return err
	}
	e.silence(r, false)
	return nil
}

// release asks the backend r.Name to release the base grant r.Grant, as the provider library
// asks for central: one that is only prepared, with r.On.
func (e *environment) release(ctx context.Context, r wire.Request) error {
	if e.external[r.Name] {
		return errExternal
	}
	var err error
	switch b := e.backends[r.Name].(type) {
	case volumeruntimev1alpha1.VolumeRuntimeServer:
		va, req := &runtimev1alpha1.VolumeAttachment{}, (*volumeruntimev1alpha1.UnpublishRequest)(nil)
		if err := json.Unmarshal(r.Grant, va); err != nil {
			return err
		}
		va.Spec.Delegation.Withdrawn = r.On
		if req, err = volumeprovider.UnpublishRequest(va); err == nil {
			_, err = b.Unpublish(ctx, req)
		}
	case networkruntimev1alpha1.NetworkRuntimeServer:
		na, req := &runtimev1alpha1.NetworkAttachment{}, (*networkruntimev1alpha1.WithdrawRequest)(nil)
		if err := json.Unmarshal(r.Grant, na); err != nil {
			return err
		}
		na.Spec.Delegation.Withdrawn = r.On
		if req, err = networkprovider.WithdrawRequest(na); err == nil {
			_, err = b.Withdraw(ctx, req)
		}
	default:
		return fmt.Errorf("no provider %q", r.Name)
	}
	if reason := eristatus.Reason(err); reason != "" {
		err = fmt.Errorf("%s: %w", reason, err)
	}
	return err
}

// silence records the silence that r begins, before it takes effect, or the end of the one
// that it ends, once it has.
func (e *environment) silence(r wire.Request, before bool) {
	last := -1
	for i, s := range e.silences {
		if s.Name == r.Name && s.Until.IsZero() {
			last = i
		}
	}
	switch r.Do {
	case wire.HostKill, wire.HostPause, wire.HostCrashAt, wire.HostReboot, wire.HostPowerOff, wire.CellCut, wire.CentralStop:
		if before && last < 0 {
			e.silences = append(e.silences, wire.Silence{Name: r.Name, From: time.Now()})
		}
	}
	switch r.Do {
	case wire.HostStart, wire.HostResume, wire.HostReboot, wire.CellJoin, wire.CentralStart:
		if !before && last >= 0 {
			e.silences[last].Until = time.Now()
		}
	}
}

// fault is what r asks for, if it can be done.
func (e *environment) fault(ctx context.Context, r wire.Request) (func(), error) {
	switch r.Do {
	case wire.CentralStop:
		return e.central.stop, nil
	case wire.CentralStart:
		return e.central.start, nil

	case wire.CellAdd:
		return func() { e.cells = append(e.cells, e.add(ctx)) }, nil

	case wire.CellAddCA, wire.CellUseCA:
		c, ok := e.simulated[r.Name]
		if !ok {
			return nil, fmt.Errorf("no cell %q", r.Name)
		}
		if r.Do == wire.CellAddCA {
			return c.addCA, nil
		}
		return func() {
			for _, h := range c.Hosts {
				e.hosts[h].trust.use(c.newCA.PEM)
			}
		}, c.mayUseCA()

	case wire.CellCut, wire.CellJoin, wire.CellStall:
		link, ok := e.links[r.Name]
		if !ok {
			return nil, fmt.Errorf("no cell %q", r.Name)
		}
		switch r.Do {
		case wire.CellCut:
			return link.Cut, nil
		case wire.CellStall:
			return func() { e.stall(r.Name, link) }, nil
		}
		return link.Join, nil

	case wire.ProviderStop, wire.ProviderStart:
		p, ok := e.providers[r.Name]
		if e.external[r.Name] {
			return nil, errExternal
		}
		if !ok {
			return nil, fmt.Errorf("no provider %q", r.Name)
		}
		if r.Do == wire.ProviderStop {
			return p.Stop, nil
		}
		return p.Restart, nil

	case wire.ProviderHalfPromotes:
		b, ok := e.backends[r.Name].(interface{ HoldPromotion(id string, hold bool) })
		if !ok {
			return nil, fmt.Errorf("no provider %q whose promotions could stop half way", r.Name)
		}
		return func() { b.HoldPromotion("", r.On) }, nil

	case wire.ProviderLosesBackend:
		if e.external[r.Name] {
			return nil, errExternal
		}
		b, ok := e.backends[r.Name].(interface{ SetAway(away bool) })
		if !ok {
			return nil, fmt.Errorf("no provider %q", r.Name)
		}
		return func() { b.SetAway(r.On) }, nil
	}

	h, ok := e.hosts[r.Name]
	if !ok {
		return nil, fmt.Errorf("no host %q", r.Name)
	}
	switch r.Do {
	case wire.HostEndMachine:
		id, err := h.active(r.Machine)
		if err != nil {
			return nil, err
		}
		return func() { h.end(id) }, nil
	case wire.HostTransfers:
		if !slices.Contains([]string{wire.TransfersEnd, wire.TransfersGoOn, wire.TransfersUnanswered}, r.Point) {
			return nil, fmt.Errorf("a live migration cannot go %q", r.Point)
		}
		return func() { h.transfers.Store(r.Point) }, nil
	case wire.HostKill:
		return h.kill, nil
	case wire.HostStart:
		return h.start, nil
	case wire.HostReboot:
		return h.reboot, nil
	case wire.HostPowerOff:
		return h.powerOff, nil
	case wire.HostMigrationGroup:
		return func() {
			h.group = &r.Group
			h.machines.SetMigrationGroup(r.Group)
		}, nil
	case wire.HostLoseAnswers:
		if err := droppable(r.Method); err != nil {
			return nil, err
		}
		if r.Count < 0 {
			return nil, fmt.Errorf("%d answers cannot be lost", r.Count)
		}
		return func() { h.machines.DropAnswers(r.Method, r.Count-h.machines.AnswersToDrop(r.Method)) }, nil
	case wire.HostDelaysCalls:
		if err := droppable(r.Method); err != nil {
			return nil, err
		}
		return func() { h.delayed.set(r.Method, r.On) }, nil
	case wire.HostIgnoreStops:
		return func() { h.machines.IgnoreStops(r.On) }, nil
	case wire.HostLateStatements:
		if r.Delay < 0 || r.Delay >= computelet.DefaultCallTimeout {
			return nil, fmt.Errorf("a statement cannot come %s late: the computelet waits for %s", r.Delay, computelet.DefaultCallTimeout)
		}
		return func() { h.late.Store(int64(r.Delay)) }, nil
	case wire.HostLosesWrites:
		return func() {
			for _, id := range h.volumes.AttachmentIDs() {
				h.volumes.SetWriteCache(id, r.On)
				h.volumes.FailFlush(id, r.On)
			}
		}, nil
	case wire.HostKeepsDisks:
		return func() {
			for _, id := range h.volumes.AttachmentIDs() {
				h.volumes.SetInUse(id, r.On)
			}
		}, nil
	case wire.HostFailsCheck:
		plugin, ok := map[string]interface{ SetUnready(bool) }{wire.NetworkSocket: h.network, wire.VolumeSocket: h.volumes}[r.Method]
		if !ok {
			return nil, fmt.Errorf("no plugin %q", r.Method)
		}
		return func() { plugin.SetUnready(r.On) }, nil
	case wire.HostKeepsRestarting:
		plugin, ok := map[string]*restarts{wire.NetworkSocket: &h.networkRestarts, wire.VolumeSocket: &h.volumeRestarts}[r.Method]
		if !ok {
			return nil, fmt.Errorf("no plugin %q", r.Method)
		}
		return func() { plugin.set(r.On) }, nil
	case wire.HostLacksDriver:
		return func() {
			drivers := "fake" // as it is made (fake.NewVolumePlugin)
			if r.On {
				drivers = "another"
			}
			h.volumes.SetCapability(capability.VolumeDrivers, drivers)
			h.volumes.Restart() // what a process says of itself stands
		}, nil
	case wire.HostFullOfDisks:
		return func() {
			room := -1
			if r.On {
				room = len(h.ephemeral.Disks())
			}
			h.ephemeral.SetRoom(room)
		}, nil
	case wire.HostTakesInterfaces:
		if r.Count < 0 {
			return nil, fmt.Errorf("a host cannot take %d interfaces", r.Count)
		}
		return func() {
			h.network.SetCapability(capability.Capacity, strconv.Itoa(r.Count))
			h.network.Restart() // what a process says of itself stands
		}, nil
	case wire.HostKeepsCAs:
		return func() { h.trust.hold(r.On) }, nil
	case wire.HostKeepsADisk:
		return func() {
			ids := h.volumes.AttachmentIDs()
			if r.On {
				ids = ids[:min(1, len(ids))]
			}
			for _, id := range ids {
				h.volumes.SetInUse(id, r.On)
			}
		}, nil
	}

	if !h.running() {
		return nil, fmt.Errorf("the host %q does not run", r.Name)
	}
	switch r.Do {
	case wire.HostStall:
		return func() { e.stall(r.Name, h.link) }, nil
	case wire.HostPause:
		return func() { h.run.pause(true) }, nil
	case wire.HostResume:
		return func() { h.run.pause(false) }, nil
	case wire.HostCrashAt:
		point, ok := map[string]string{wire.CrashBeforeCall: computelet.JournalFaultIntentRecorded, wire.CrashAfterCall: computelet.JournalFaultOutcome}[r.Point]
		if !ok {
			return nil, fmt.Errorf("no crash point %q", r.Point)
		}
		return func() { h.run.crashAt(point) }, nil
	}
	return nil, fmt.Errorf("unknown request %q", r.Do)
}

// stall is no silence of who: that is still to be heard.
func (e *environment) stall(who string, link *testenv.Link) {
	e.log.Info("connections go silent", "of", who, "connections", link.Stall())
}

// awaitCrash waits until the host's computelet reached the point where it is
// to crash, if there is one.
func (e *environment) awaitCrash(ctx context.Context, name string) error {
	e.mu.Lock()
	var crashed <-chan struct{}
	if h, ok := e.hosts[name]; ok && h.run != nil {
		crashed = h.run.crash()
	}
	e.mu.Unlock()
	if crashed == nil {
		return nil
	}
	select {
	case <-crashed:
		return nil
	case <-ctx.Done():
		return errors.New("the computelet has not come to the point where it is to crash")
	}
}

// operate tells ready, and answers requests until ctx ends.
func (e *environment) operate(ctx context.Context, c wire.Config, status wire.Status, ready func(wire.Status) error) error {
	stop, err := e.control(ctx, c, status)
	if err != nil {
		return err
	}
	defer stop()
	e.log.Info("ready")
	if err := ready(status); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}
