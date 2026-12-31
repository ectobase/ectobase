//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package sim

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/eri/socket"
	"github.com/ectobase/ectobase/internal/sim/wire"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// The faults act on the simulated parts and on the processes around them,
// and return once they have taken effect there; what the control plane makes
// of them shows in its APIs. Repeating one is no error: a killed host stays
// killed. If ctx ends first, the fault may still happen.
//
// A fault lasts until it is undone. A test that shares an environment undoes
// its own.

// ErrExternal is the error of a fault in a part that is not simulated.
var ErrExternal = errors.New("not simulated")

// CrashPoint is where a computelet crashes (Host.CrashAt).
type CrashPoint string

const (
	// CrashBeforeCall is after the computelet recorded in its journal that
	// it will call a provider, and before the call.
	CrashBeforeCall CrashPoint = wire.CrashBeforeCall
	// CrashAfterCall is after the provider did what the computelet asked
	// for, and before the computelet recorded that.
	CrashAfterCall CrashPoint = wire.CrashAfterCall
)

// Kill ends the host's computelet as a crash or the loss of its network
// does: no request leaves it any more. The machines on the host run on. The
// cell declares the host lost after a while.
func (h *Host) Kill(ctx context.Context) error { return h.ask(ctx, wire.HostKill) }

// Start starts the host's computelet with the journal it had, if it does not
// run. After CrashAt it first waits for the crash.
//
// A host that its cell declared lost says that it has returned, and the cell
// takes the loss back once the host let go of what was ended meanwhile.
func (h *Host) Start(ctx context.Context) error { return h.ask(ctx, wire.HostStart) }

// Pause holds the computelet's requests to the cell until Resume.
func (h *Host) Pause(ctx context.Context) error { return h.ask(ctx, wire.HostPause) }

// Resume sends the requests that Pause held.
func (h *Host) Resume(ctx context.Context) error { return h.ask(ctx, wire.HostResume) }

// Stall makes the connections of the computelet to the cell dead without closing them, as
// when a machine between the two dies: what goes in is lost, and nothing comes out. New
// connections work, so there is nothing to undo: the computelet has to notice.
func (h *Host) Stall(ctx context.Context) error { return h.ask(ctx, wire.HostStall) }

// Reboot is Kill and Start of a host that rebooted in between: of what was
// on it, only the computelet's journal is left.
func (h *Host) Reboot(ctx context.Context) error { return h.ask(ctx, wire.HostReboot) }

// PowerOff ends the host as the loss of its power does: nothing of it runs any more, neither
// the computelet nor a machine. Start and Reboot boot it.
func (h *Host) PowerOff(ctx context.Context) error { return h.ask(ctx, wire.HostPowerOff) }

// SetMigrationGroup sets the migration group the simulated machine runtime
// reports, also on the next boot. It returns the label value the computelet
// will set. An empty group removes the label and rules out live moves.
func (h *Host) SetMigrationGroup(ctx context.Context, group string) (string, error) {
	answer, err := h.env.query(ctx, wire.Request{Do: wire.HostMigrationGroup, Name: h.name, Group: group})
	return answer.GroupLabel, err
}

// MigrationGroup is the group the machine runtime reports, before the
// computelet makes a label of it. Keep this value to undo SetMigrationGroup.
func (h *Host) MigrationGroup(ctx context.Context) (string, error) {
	conn, err := socket.Dial("unix://" + wire.RuntimeSocket(h.env.sockets, h.name))
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Close() }()
	info, err := identityv1alpha1.NewIdentityClient(conn).GetInfo(ctx, &identityv1alpha1.GetInfoRequest{})
	if err != nil {
		return "", fmt.Errorf("the migration group of host %s: %w", h.name, err)
	}
	return info.GetCapabilities()[capability.MigrationGroup], nil
}

// LoseAnswers makes the host's machine runtime do what the next n calls of
// method ask for, and answer UNAVAILABLE; with 0 it answers again. method is a
// call that changes a machine, such as "CreateMachine".
func (h *Host) LoseAnswers(ctx context.Context, method string, n int) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostLoseAnswers, Name: h.name, Method: method, Count: n})
}

// DelaysCalls says whether the calls of method to the host's machine runtime are on their
// way for long from now on: each gets the answer UNAVAILABLE at once, and does nothing yet.
// Those that were delayed arrive, in order, once that ends. Of UpdatePower it is only those
// that power a machine on. method is one of LoseAnswers.
func (h *Host) DelaysCalls(ctx context.Context, method string, delays bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostDelaysCalls, Name: h.name, Method: method, On: delays})
}

// IgnoreStops says whether the guests on the host ignore from now on that they are to shut
// down, as a real one may for as long as it likes. Those that ignored it do it once that
// ends.
func (h *Host) IgnoreStops(ctx context.Context, ignore bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostIgnoreStops, Name: h.name, On: ignore})
}

// LateStatements makes the host's volume plugin wait for the time by before it lets go of a
// volume, as one that has much to flush: so the host's statement that nothing writes there
// any more comes that much later than all else that the host says. With 0 it no longer waits.
func (h *Host) LateStatements(ctx context.Context, by time.Duration) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostLateStatements, Name: h.name, Delay: by})
}

// LosesWrites says whether a flush of the volumes that the host has now fails for good: the
// host lets go of them, and says that it does not know whether everything was written.
func (h *Host) LosesWrites(ctx context.Context, loses bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostLosesWrites, Name: h.name, On: loses})
}

// KeepsDisks says whether the host's volume plugin cannot let go of the volumes that it has
// now, and so says nothing of them. The host itself is well.
func (h *Host) KeepsDisks(ctx context.Context, keeps bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostKeepsDisks, Name: h.name, On: keeps})
}

// KeepsADisk is KeepsDisks for one of the volumes that the host has now, whichever.
func (h *Host) KeepsADisk(ctx context.Context, keeps bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostKeepsADisk, Name: h.name, On: keeps})
}

// Plugin is one of a host's plugins (Host.FailsCheck, Host.KeepsRestarting).
type Plugin string

const (
	// NetworkPlugin is that of the NetworkPlugin of NetworkClass.
	NetworkPlugin Plugin = wire.NetworkSocket
	// VolumePlugin is that of the simulated storage.
	VolumePlugin Plugin = wire.VolumeSocket
)

// FailsCheck says whether the host's plugin fails its check from now on, as one does whose
// backend it cannot reach: it answers, and what it has stays, but the host takes nothing new
// that needs it. That begins after a few probes (--probe-failure-threshold of the computelet).
func (h *Host) FailsCheck(ctx context.Context, plugin Plugin, fails bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostFailsCheck, Name: h.name, Method: string(plugin), On: fails})
}

// KeepsRestarting says whether the host's plugin restarts again and again from now on: each
// time that it has passed a probe it restarts, and the next probe meets it as it starts. So
// it never fails two in a row.
func (h *Host) KeepsRestarting(ctx context.Context, plugin Plugin, restarts bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostKeepsRestarting, Name: h.name, Method: string(plugin), On: restarts})
}

// TakesInterfaces has the host's plugin of the simulated network take n interfaces from now
// on, those that it has included. With 0 it takes any number, as at the start.
func (h *Host) TakesInterfaces(ctx context.Context, n int) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostTakesInterfaces, Name: h.name, Count: n})
}

// LacksDriver says whether the host's volume plugin serves another storage than the simulated
// one from now on, as on a host without the plugin that a volume needs. That does not end by
// itself, and central does not know it: it counts the room of such a host.
func (h *Host) LacksDriver(ctx context.Context, lacks bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostLacksDriver, Name: h.name, On: lacks})
}

// KeepsCAs says whether the host keeps the CAs that it has for live migration, whatever new
// ones its cell gets, as one does whose files are not updated.
func (h *Host) KeepsCAs(ctx context.Context, keeps bool) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostKeepsCAs, Name: h.name, On: keeps})
}

// Transfers is how the transfers of guests go that begin on a host, in a live migration.
type Transfers string

const (
	// TransfersEnd: each is done at once. It is the default.
	TransfersEnd Transfers = wire.TransfersEnd
	// TransfersGoOn: each stays under way until it is cancelled, or its VM ends.
	TransfersGoOn Transfers = wire.TransfersGoOn
	// TransfersUnanswered: the guest arrives at once, and the host it left never learns
	// that: the transfer stays under way for it, whatever it is asked and also if the VM
	// ends.
	TransfersUnanswered Transfers = wire.TransfersUnanswered
)

// Transfers says how the transfers go that begin on the host from now on.
func (h *Host) Transfers(ctx context.Context, how Transfers) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostTransfers, Name: h.name, Point: string(how)})
}

// CrashAt makes the computelet crash the next time it comes to point, in
// whatever call. Start waits for that.
func (h *Host) CrashAt(ctx context.Context, point CrashPoint) error {
	return h.env.ask(ctx, wire.Request{Do: wire.HostCrashAt, Name: h.name, Point: string(point)})
}

// Run is a machine that a host's runtime was asked to run.
type Run struct {
	// Machine is the UID of the Machine.
	Machine types.UID
	Epoch   int64
}

// Runs returns each machine that the host's runtime was asked to run since the host's
// last boot, in order and with repeats, whatever it answered. So one that is not among
// them did not run there, not even for a moment that the APIs do not show.
func (h *Host) Runs(ctx context.Context) ([]Run, error) {
	answer, err := h.env.query(ctx, wire.Request{Do: wire.HostRuns, Name: h.name})
	if err != nil {
		return nil, err
	}
	runs := make([]Run, 0, len(answer.Runs))
	for _, r := range answer.Runs {
		runs = append(runs, Run{Machine: types.UID(r.Machine), Epoch: r.Epoch})
	}
	return runs, nil
}

// Silence is a time in which a fault kept something from being heard: a host that was
// killed, paused, rebooted or told to crash, a cell cut off from central, or central
// itself.
type Silence struct {
	// Name is the host's or the cell's; empty for central.
	Name string
	From time.Time
	// Until is zero as long as nobody undid the fault.
	Until time.Time
}

// Silences are those since the environment started, whoever asked for the fault. A host
// or a cell that is declared lost without one was lost for another reason.
func (e *Env) Silences(ctx context.Context) ([]Silence, error) {
	answer, err := e.query(ctx, wire.Request{Do: wire.Silences})
	if err != nil {
		return nil, err
	}
	silences := make([]Silence, 0, len(answer.Silences))
	for _, s := range answer.Silences {
		silences = append(silences, Silence(s))
	}
	return silences, nil
}

// Devices returns the attachments whose disk or interface a machine on the host has now,
// by the names that they have at their providers.
func (h *Host) Devices(ctx context.Context) ([]string, error) {
	answer, err := h.env.query(ctx, wire.Request{Do: wire.HostDevices, Name: h.name})
	return answer.Devices, err
}

// Running are the machines that run on the host now, as its machine runtime says. They
// run on while the host is killed, as on one that lost its network.
func (h *Host) Running(ctx context.Context) ([]Run, error) {
	conn, err := socket.Dial("unix://" + wire.RuntimeSocket(h.env.sockets, h.name))
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	answer, err := machinev1alpha1.NewMachineRuntimeClient(conn).ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
	if err != nil {
		return nil, fmt.Errorf("the machines of the host %s: %w", h.name, err)
	}
	var runs []Run
	for _, m := range answer.GetMachines() {
		if m.GetState() == machinev1alpha1.MachineState_MACHINE_STATE_RUNNING {
			runs = append(runs, Run{Machine: types.UID(m.GetRef().GetMachineId()), Epoch: m.GetRef().GetEpoch()})
		}
	}
	return runs, nil
}

func (h *Host) ask(ctx context.Context, do string) error {
	return h.env.ask(ctx, wire.Request{Do: do, Name: h.name})
}

// AddCell starts one more cell, with as many hosts as the others, while they run, and
// returns once they run. Central places Machines on it once it is Trusted, which takes the
// hosts of all cells. It is not for use beside Cells.
func (e *Env) AddCell(ctx context.Context) (*Cell, error) {
	answer, err := e.query(ctx, wire.Request{Do: wire.CellAdd})
	if err != nil {
		return nil, err
	}
	if err := e.addCells(answer.Cells); err != nil {
		return nil, err
	}
	return e.cells[len(e.cells)-1], nil
}

// AddCA gives the cell a second CA beside its own, the first step of a change of its key.
func (c *Cell) AddCA(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CellAddCA, Name: c.name})
}

// UseNewCA has the new CA sign what the cell's hosts show each other in a live migration.
// As in a deployment, it is refused until every connected cell has the CA.
func (c *Cell) UseNewCA(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CellUseCA, Name: c.name})
}

// Disconnect cuts the cell off from central. Its own control plane and its
// hosts run on, and other cells are not affected.
func (c *Cell) Disconnect(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CellCut, Name: c.name})
}

// Connect undoes Disconnect.
func (c *Cell) Connect(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CellJoin, Name: c.name})
}

// Stall makes the connections of the cell's agent to central dead, as Host.Stall does.
func (c *Cell) Stall(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CellStall, Name: c.name})
}

// Stop stops central's API servers and controllers. What central stored
// stays, and so do the simulated providers.
func (c *Central) Stop(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CentralStop})
}

// Start undoes Stop, and returns once central's API is served again. Config
// stays valid.
func (c *Central) Start(ctx context.Context) error {
	return c.env.ask(ctx, wire.Request{Do: wire.CentralStart})
}

// Provider is a provider's controller at central. One that the caller runs has no faults
// here (ErrExternal).
type Provider struct {
	env  *Env
	name string
}

// Provider is the provider of the NetworkPlugin or VolumePool name. Its
// methods fail if there is none.
func (e *Env) Provider(name string) *Provider { return &Provider{env: e, name: name} }

// Config reaches central as the identity of a provider of Options.Networks or
// Options.Storages.
func (p *Provider) Config() (*rest.Config, error) {
	return load(wire.ProviderKubeconfig(p.env.dir, p.name))
}

// Cells is what such a provider finds and serves the cells with, by its certificate for
// them: Options.Cells of networkprovider and of volumeprovider is providercell.New of it. The
// environment made the ConfigMap in it, lets the provider use it, and keeps KnownCells as it
// is.
func (p *Provider) Cells() providercell.Config {
	dir := wire.ProviderCells(p.env.dir, p.name)
	return providercell.Config{CertificateDir: filepath.Join(dir, "certificate"), KnownCells: filepath.Join(dir, "known"),
		ConfigMap: types.NamespacedName{Namespace: runtimev1alpha1.ProviderNamespace, Name: wire.ProviderKnownCells(p.name)}}
}

// Stop stops the provider's controller. What it did in its backend stays,
// and so do its plugins on the hosts.
func (p *Provider) Stop(ctx context.Context) error {
	return p.env.ask(ctx, wire.Request{Do: wire.ProviderStop, Name: p.name})
}

// Start undoes Stop.
func (p *Provider) Start(ctx context.Context) error {
	return p.env.ask(ctx, wire.Request{Do: wire.ProviderStart, Name: p.name})
}

// LosesBackend says whether the provider's backend is away from now on: its controller
// runs on, and says of every host that the provider is not ready for it.
func (p *Provider) LosesBackend(ctx context.Context, away bool) error {
	return p.env.ask(ctx, wire.Request{Do: wire.ProviderLosesBackend, Name: p.name, On: away})
}

// HalfPromotes says whether a promotion at the storage provider stops half way from now
// on, as when the provider dies in between: the target may write already, and neither the
// record nor anybody else says so (Holdings.HalfPromoted). Asked again after that ends, the
// provider finishes it.
func (p *Provider) HalfPromotes(ctx context.Context, stops bool) error {
	return p.env.ask(ctx, wire.Request{Do: wire.ProviderHalfPromotes, Name: p.name, On: stops})
}

// TakesBack sends the backend a release of grant, the grant of an assignment, by a central
// that takes the delegation back as only prepared, whatever has become of it since. A
// refusal is the error, with its reason.
func (p *Provider) TakesBack(ctx context.Context, grant client.Object) error {
	return p.release(ctx, grant, true)
}

// Releases is TakesBack by a central that ends the delegation although it is valid. The
// grant itself stays as it is.
func (p *Provider) Releases(ctx context.Context, grant client.Object) error {
	return p.release(ctx, grant, false)
}

func (p *Provider) release(ctx context.Context, grant client.Object, onlyPrepared bool) error {
	raw, err := json.Marshal(grant)
	if err != nil {
		return err
	}
	return p.env.ask(ctx, wire.Request{Do: wire.ProviderReleases, Name: p.name, Grant: raw, On: onlyPrepared})
}

// Attach is the running environment in dir, which another process started.
// Its Stop only lets go of it, and its Wait returns when the environment
// ends or Stop was called.
func Attach(dir string) (*Env, error) {
	dir, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	e := &Env{dir: dir, stopped: make(chan struct{}), done: make(chan struct{})}
	conn, err := e.dial(context.Background())
	if err != nil {
		return nil, fmt.Errorf("attaching to the environment in %s: %w", dir, err)
	}
	status := wire.Status{}
	answers := json.NewDecoder(conn)
	if err = json.NewEncoder(conn).Encode(wire.Request{Do: wire.AttachRequest}); err == nil {
		if err = answers.Decode(&status); err == nil {
			err = e.connect(status)
		}
	}
	if err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("attaching to the environment in %s: %w", dir, err)
	}
	e.end = func() { _ = conn.Close() }
	go func() {
		// It says no more: this returns when the connection ends.
		_ = answers.Decode(&status)
		select {
		case <-e.stopped:
		default:
			e.err = fmt.Errorf("the environment in %s ended", dir)
			_ = conn.Close()
		}
		close(e.done)
	}()
	return e, nil
}

// ask is query for a request that is answered with no more than its success.
func (e *Env) ask(ctx context.Context, r wire.Request) error {
	_, err := e.query(ctx, r)
	return err
}

// query sends r to the simulator and waits for its answer.
func (e *Env) query(ctx context.Context, r wire.Request) (wire.Status, error) {
	what := strings.TrimSpace(r.Do + " " + r.Name)
	conn, err := e.dial(ctx)
	if err != nil {
		return wire.Status{}, fmt.Errorf("%s: %w", what, err)
	}
	defer func() { _ = conn.Close() }()
	// The simulator sees the end of the connection and gives up.
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	answer := wire.Status{}
	if err = json.NewEncoder(conn).Encode(r); err == nil {
		err = json.NewDecoder(conn).Decode(&answer)
	}
	switch {
	case err != nil && ctx.Err() != nil:
		return wire.Status{}, fmt.Errorf("%s: %w", what, context.Cause(ctx))
	case err != nil:
		return wire.Status{}, fmt.Errorf("%s: the simulator does not answer: %w", what, err)
	case answer.External:
		return wire.Status{}, fmt.Errorf("%s: %w", what, ErrExternal)
	case answer.Error != "":
		return wire.Status{}, fmt.Errorf("%s: %s", what, answer.Error)
	}
	return answer, nil
}

func (e *Env) dial(ctx context.Context) (net.Conn, error) {
	path := wire.ControlSocket(e.dir)
	// The path of the link may be too long for a socket.
	if target, err := os.Readlink(path); err == nil {
		path = target
	}
	conn, err := (&net.Dialer{}).DialContext(ctx, "unix", path)
	if err != nil {
		return nil, fmt.Errorf("no environment runs there, or it is still starting: %w", err)
	}
	return conn, nil
}
