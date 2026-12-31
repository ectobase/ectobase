// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net"
	"slices"
	"strings"
	"sync"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	coordinationv1ac "k8s.io/client-go/applyconfigurations/coordination/v1"
	metav1ac "k8s.io/client-go/applyconfigurations/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// endpointMachineRuntime is the MachineRuntime endpoint, as eriCall names it. A
// plugin's is its socket.
const endpointMachineRuntime = "MachineRuntime"

// endpoints is what the heartbeat last learned about the host's ERI
// endpoints, and how the calls to the MachineRuntime fared.
type endpoints struct {
	mu    sync.RWMutex
	ready bool
	// generation is the host's present one (see ensureGeneration), ended whether
	// it has ended, and changed wakes the instance reconciler once either changes.
	generation string
	ended      bool
	changed    chan event.GenericEvent
	// pass is held by each pass of the instance reconciler, and while the host
	// takes another generation because the present one has ended. So passes run one at
	// a time. The controller makes no more anyway (MaxConcurrentReconciles is 1);
	// raising that needs an RWMutex here.
	pass        sync.Mutex
	deviceKinds []corev1alpha1.DeviceKind
	// plugins are the network plugins the host has, by name (see
	// HostPlugins), and volumes its volume plugins (see HostVolumePlugins).
	plugins map[string]pluginConn
	volumes map[string]volumeConn
	// volumeRevision changes when the runtime fails its check or the
	// observed volume plugins change, even between two passes of one VM.
	volumeRevision uint64
	// timeouts counts the lists of the MachineRuntime's machines that timed out since
	// it last answered a call (see stalled).
	timeouts int
	// liveKnown: a check of the MachineRuntime passed; liveMissing are the
	// live-migration capabilities the last one lacked (see setRuntime).
	liveKnown   bool
	liveMissing []string
}

// answered records that the MachineRuntime answered a call, whichever it was. An error
// is an answer too.
func (e *endpoints) answered() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.timeouts = 0
}

// listTimedOut records that the MachineRuntime did not list its machines in time.
func (e *endpoints) listTimedOut() {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.timeouts++
}

// stalled returns an error once the last threshold lists of the MachineRuntime's
// machines all timed out, and it answered nothing else meanwhile: a probe can pass while
// the runtime does nothing. The heartbeat then reports the host not Ready and stops
// renewing its Lease.
//
// Only the list counts, as it is about the whole runtime. Each call of the instance
// reconciler is about one VM, which may be all that hangs. It holds that VM, or closes
// the host by the record's rule (HostAllocationSpec.HoldsHost), as a CreateMachine does.
// A plugin serves no call about the whole of it but its probe, so nothing is counted there.
func (e *endpoints) stalled(threshold int) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.timeouts >= threshold {
		return fmt.Errorf("the last %d ListMachines calls timed out", e.timeouts)
	}
	return nil
}

// set records a beat's outcome, all under one lock, so the instance
// reconciler never sees the host ready without its plugins: ready, the
// device kinds the MachineRuntime consumes, and the network and volume
// plugins the host has, by name. A beat that is not ready sets only that,
// and keeps the kinds and plugins the last ready one found: a pass that read
// the host ready just before still finds them, and does not take every
// plugin for gone over a beat that failed to reach the apiserver.
func (e *endpoints) set(ready bool, kinds []corev1alpha1.DeviceKind, plugins map[string]pluginConn, volumes map[string]volumeConn) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !ready || !maps.EqualFunc(e.volumes, volumes, func(a, b volumeConn) bool {
		return a.Ready == b.Ready && a.Endpoint == b.Endpoint && a.InstanceID == b.InstanceID
	}) {
		e.volumeRevision++
	}
	e.ready = ready
	if ready {
		e.deviceKinds, e.plugins, e.volumes = kinds, plugins, volumes
	}
}

// setGeneration records the host's present generation, and whether it has ended.
// Every instance is looked at anew once either changes.
func (e *endpoints) setGeneration(name string, ended bool) {
	e.mu.Lock()
	changed := e.generation != name || e.ended != ended
	e.generation, e.ended = name, ended
	e.mu.Unlock()
	if changed {
		select {
		case e.changed <- event.GenericEvent{Object: &runtimev1alpha1.Host{}}:
		default: // one waits already, or nobody listens
		}
	}
}

// Ended reports whether the host's present generation has ended. That stays so.
func (e *endpoints) Ended() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.ended
}

// Generation is the host's present generation.
func (e *endpoints) Generation() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.generation
}

// notReady records a beat that failed before it learned the host's kinds
// and plugins (see set).
func (e *endpoints) notReady() { e.set(false, nil, nil, nil) }

// setRuntime records what the MachineRuntime's capabilities caps, from a
// check that passed, say of live migration (see LiveMigrationRefusal). A
// check that fails records nothing: it says nothing of the capabilities.
func (e *endpoints) setRuntime(caps map[string]string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.liveKnown, e.liveMissing = true, capability.LiveMigrationMissing(caps)
}

// LiveMigrationRefusal says why this host's MachineRuntime may not take part
// in a live migration, as source or as target (design §4.24): it lacks one
// of the capabilities the protocol needs, or no check passed yet, so they
// are unknown; "" when it may. It is the runtime side of the gate central
// and the scheduler apply by the Host's live-migration label, which may lag.
func (e *endpoints) LiveMigrationRefusal() string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	switch {
	case !e.liveKnown:
		return "no check of the host's MachineRuntime passed yet: its live-migration capabilities are unknown"
	case len(e.liveMissing) > 0:
		return "the host's MachineRuntime does not advertise " + strings.Join(e.liveMissing, ", ") + `: it takes no part in a live migration`
	}
	return ""
}

// lacksLiveMigration: a check passed, and the runtime said that it has no live migration.
func (e *endpoints) lacksLiveMigration() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.liveKnown && len(e.liveMissing) > 0
}

// Ready reports whether the last check passed and the Host was registered.
func (e *endpoints) Ready() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.ready
}

// DeviceKinds are the device kinds the MachineRuntime consumes.
func (e *endpoints) DeviceKinds() []corev1alpha1.DeviceKind {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return slices.Clone(e.deviceKinds)
}

// pluginConn is a network plugin the host has: its socket, the client of
// its NetworkPlugin service, and the device kinds the host realizes through
// it.
type pluginConn struct {
	name, endpoint string
	kinds          []corev1alpha1.DeviceKind
	client         networkpluginv1alpha1.NetworkPluginClient
	// ready: it passed its last check. Nothing is called through it
	// otherwise.
	ready bool
}

// Plugin returns the network plugin name, if the host has it and it passed
// its last check.
func (e *endpoints) Plugin(name string) (pluginConn, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	p, ok := e.plugins[name]
	return p, ok && p.ready
}

// volumeConn is a volume plugin the host has: its socket and the client of
// its VolumePlugin service.
type volumeConn struct {
	HostVolumePlugin
	client   volumepluginv1alpha1.VolumePluginClient
	revision uint64
}

// VolumePlugin returns the volume plugin name, if the host has it and it
// passed its last check: an attachment is only ever acted on through the
// plugin that staged it.
func (e *endpoints) VolumePlugin(name string) (volumeConn, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	p, ok := e.volumes[name]
	switch {
	case !ok:
		return volumeConn{}, fmt.Errorf("%w: the host does not have volume plugin %q", errPluginUnavailable, name)
	case !p.Ready:
		return volumeConn{}, fmt.Errorf("%w: volume plugin %q fails its check", errPluginUnavailable, name)
	}
	p.revision = e.volumeRevision
	return p, nil
}

// VolumePlugins returns every volume plugin the host has. One that failed its
// last check, or none at all, is an error.
func (e *endpoints) VolumePlugins() ([]volumeConn, error) {
	e.mu.RLock()
	names := slices.Sorted(maps.Keys(e.volumes))
	e.mu.RUnlock()
	if len(names) == 0 {
		return nil, fmt.Errorf("%w: the host has no volume plugin", errPluginUnavailable)
	}
	all := make([]volumeConn, 0, len(names))
	for _, name := range names {
		p, err := e.VolumePlugin(name)
		if err != nil {
			return nil, err
		}
		all = append(all, p)
	}
	return all, nil
}

// VolumePluginFor returns the volume plugin a new attachment of driver is
// staged through: the one plugin of the host that claims it, if it passed
// its last check. A driver two plugins claim is errAmbiguousDriver.
func (e *endpoints) VolumePluginFor(driver string) (volumeConn, error) {
	e.mu.RLock()
	var claim []string
	ambiguous := false
	for _, name := range slices.Sorted(maps.Keys(e.volumes)) {
		if p := e.volumes[name]; slices.Contains(p.Drivers, driver) {
			claim = append(claim, name)
			ambiguous = ambiguous || slices.Contains(p.Ambiguous, driver)
		}
	}
	e.mu.RUnlock()
	switch {
	case len(claim) == 0:
		return volumeConn{}, fmt.Errorf("%w: no volume plugin of the host serves driver %s", errPluginUnavailable, driver)
	case len(claim) > 1 || ambiguous:
		return volumeConn{}, fmt.Errorf("%w: driver %s (plugin %s)", errAmbiguousDriver, driver, strings.Join(claim, ", "))
	}
	return e.VolumePlugin(claim[0])
}

// heartbeat registers the Host and keeps it current. Every beat
// (Options.ProbePeriod) it:
//   - checks the MachineRuntime and every plugin socket (see pluginSockets)
//   - applies the Host, its Ready condition, its storage addresses, and its
//     network and volume plugins with their conditions
//   - renews the Lease, but only while the MachineRuntime is usable: it
//     passes its check, and it lists its machines (see endpoints.stalled)
//
// A host whose MachineRuntime fails therefore goes stale, and the host
// scheduler stops binding instances to it.
//
// A plugin that fails its check is only listed not ready: the host stays Ready for
// everything that does not need it, and keeps its running machines. Nothing
// is called through it meanwhile, so a wedged socket does not hold the
// instance reconciler's single worker either.
//
// The Host shows a failure only once Options.ProbeFailureThreshold probes in a row failed
// (see probed). The Lease and the instance reconciler go by each probe.
type heartbeat struct {
	client client.Client
	// reader reads the CellIdentity past the cache: a host may only get it.
	reader client.Reader
	opts   Options
	eps    *endpoints

	// session is this process's computelet session, chosen at start, and
	// hostUID the Host incarnation its last apply answered with: the host
	// Lease is held by <hostUID>/<session> (cell allocation and fencing
	// design §4.21), evidence only for that incarnation.
	session string
	hostUID types.UID
	// loss is the loss that the host has to say it returned from (see learnLoss).
	loss string
	// cellUID is the UID of the cell's ComputeCell, once the CellIdentity was read.
	cellUID types.UID

	// journal is the session's operation journal, verified against the
	// host Lease's annotation once (journalChecked), and eri the session
	// every ERI call goes through, ended on a Host UID change.
	journal        *Journal
	eri            *Session
	journalChecked bool
	// leaseJournal is the journal the host Lease named when the journal
	// was checked: kept on the Lease while this session's journal is not
	// verified, since only a cell admin removes it (design §4.19).
	leaseJournal string
	// settledAt is when settle last tried.
	settledAt time.Time
	// pending is the name that was journaled for the host, but not seen on its Host
	// yet, and held what keeps it from another name (see ensureGeneration).
	pending, held string

	// runtime is the socket of Options.MachineRuntime.
	runtime *pluginSocket
	// machines is the MachineRuntime the inventory lists (report);
	// sequence numbers this session's reports, reported is the last one
	// written.
	machines machinev1alpha1.MachineRuntimeClient
	// promises is the runtime's provider if it promises safe retry of an operation
	// now, or "" (sessionConn.safeRetry).
	promises func(context.Context, JournalOp) string
	sequence int64
	reported *inventoryReport

	// readyStatus is the Host's Ready status, and readySince when it took it.
	readyStatus metav1.ConditionStatus
	readySince  metav1.Time

	// migration are the Host's migration labels as the last check that
	// passed computed them (see MigrationLabels); known once one passed.
	migration      map[string]string
	migrationKnown bool
	// trust is the number of the CAs that the runtime named when it last passed its
	// check, and cellTrust the one that the cell counts on, once read (see behind).
	trust, cellTrust int64
	cellTrustKnown   bool

	// detect lists the host's interface addresses (net.InterfaceAddrs when
	// nil), and detected are the storage addresses it last gave, used while
	// Options.StorageAddresses is empty (see storageAddresses).
	detect   func() ([]net.Addr, error)
	detected []string

	// sockets are the host's plugin sockets, and plugins what the last beat
	// whose MachineRuntime check passed found of them (see checkPlugins).
	sockets *pluginSockets
	plugins hostPlugins
	// probedRuntime is what the probes of the MachineRuntime came to, and probedPlugins
	// those of each plugin socket, by endpoint.
	probedRuntime probed
	probedPlugins map[string]*probed
	// networkReady and volumesReady are when the plugin conditions took
	// their status.
	networkReady, volumesReady since
}

// hostPlugins are a host's plugins, and the conditions of both kinds.
type hostPlugins struct {
	network      []HostPlugin
	networkReady metav1.Condition
	volume       []HostVolumePlugin
	volumesReady metav1.Condition
	// sockets are the plugins' sockets, by endpoint.
	sockets map[string]*pluginSocket
	// missed are the endpoints that failed this beat's probe, and are listed as if they
	// had passed (see probed): nothing is called through them.
	missed map[string]bool
}

// probed is what the probes of one endpoint came to. The Host goes on to say of it what it
// said when it last passed, until Options.ProbeFailureThreshold probes in a row failed: a
// probe that meets a plugin as it starts must not close the host for a whole period. Before
// it passed once, it is not ready.
type probed struct {
	// info is what it said of itself when it last passed; nil: it is not ready.
	info *identityv1alpha1.GetInfoResponse
	// failed counts the probes that failed since.
	failed int
	// socket is a plugin's, as it was last there.
	socket *pluginSocket
}

func (p *probed) ready() bool { return p.info != nil }

// take takes the outcome of one more probe: err, and what the endpoint says of itself (nil:
// nothing). A failure that does not pass by itself counts at once (see passes), and so does
// another provider at the endpoint.
func (p *probed) take(info *identityv1alpha1.GetInfoResponse, err error, threshold int) {
	if err == nil {
		p.info, p.failed = info, 0
		return
	}
	p.failed++
	if p.failed >= threshold || !passes(err) || info != nil && info.GetProvider() != p.info.GetProvider() {
		p.info = nil
	}
}

// since is when a condition took its status.
type since struct {
	status metav1.ConditionStatus
	at     metav1.Time
}

// of is when c took its status, now if it changed.
func (s *since) of(c metav1.Condition) metav1.Time {
	if s.status != c.Status {
		s.status, s.at = c.Status, metav1.Now()
	}
	return s.at
}

// Start beats until ctx is done, or until the session's tenure ends: the
// Host's UID changes (ErrHostReplaced). Then the session ends (design §4.19): no
// new ERI call is made, the calls in flight are waited for and their outcomes
// recorded, and Start returns the error, which stops the computelet. Its
// supervisor starts a new session, for the new incarnation.
//
// A host that was declared lost goes on: it says that it has returned (see
// ensureGeneration), and renews its Lease once the hostwatch took the marker off.
func (h *heartbeat) Start(ctx context.Context) error {
	ticker := time.NewTicker(h.opts.ProbePeriod)
	defer ticker.Stop()
	for {
		if err := h.beat(ctx); errors.Is(err, ErrHostReplaced) {
			log := ctrl.LoggerFrom(ctx).WithName("heartbeat").WithValues("host", h.opts.HostName)
			log.Info("this session's tenure ended: ending it", "reason", err.Error())
			if qerr := h.eri.End(h.opts.CallTimeout + h.opts.LeaseDuration/4); qerr != nil {
				log.Error(qerr, "quiescing the session")
			}
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// NeedLeaderElection is false: every computelet heartbeats its own host.
func (h *heartbeat) NeedLeaderElection() bool { return false }

// beat runs one heartbeat. It returns ErrHostReplaced once the Host's UID
// is no longer the one this session serves; nothing else ends a beat in error (each
// failure is logged, and the next beat tries again).
func (h *heartbeat) beat(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("heartbeat").WithValues("host", h.opts.HostName)
	caps, checkErr := h.check(ctx)
	// What the Host says waits for the threshold of failed probes; the Lease and the
	// instance reconciler go by this one.
	usableErr, shownErr := checkErr, checkErr
	if h.probedRuntime.ready() {
		shownErr = nil
	}
	if err := h.eps.stalled(h.opts.RuntimeStallThreshold); err != nil {
		err = fmt.Errorf("MachineRuntime endpoint: %w", err)
		if usableErr == nil {
			usableErr = err
		}
		if shownErr == nil {
			shownErr = err
		}
	}
	migration, err := h.migrationLabels(ctx, caps, checkErr)
	if err != nil {
		h.eps.notReady()
		log.Error(err, "reading the host's migration labels")
		return nil
	}
	behind, err := h.behind(ctx, migration)
	if err != nil {
		h.eps.notReady()
		log.Error(err, "comparing the host's CAs with the cell's")
		return nil
	}
	ready := HostReady(shownErr)
	if behind != "" {
		delete(migration, runtimev1alpha1.LabelLiveMigration)
		if shownErr == nil {
			ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, runtimev1alpha1.ReasonTrustBehind, behind
		}
	}
	addresses, err := h.storageAddresses()
	if err != nil {
		log.Error(err, "keeping the host's last detected addresses")
	}
	plugins := h.checkPlugins(ctx, caps, checkErr)
	// The journal says which name the host works under, whatever its Host shows.
	if err := h.checkJournal(ctx); err != nil {
		log.Error(err, "verifying the operation journal against the host Lease")
		if !h.journalChecked {
			h.eps.notReady()
			return nil
		}
	}
	if err := h.applyHost(ctx, ready, migration, addresses, plugins); err != nil {
		h.eps.notReady()
		if errors.Is(err, ErrHostReplaced) {
			return err
		}
		log.Error(err, "registering the host")
		return nil
	}
	if err := h.applyRuntimeReport(ctx, HostReady(shownErr), h.probedRuntime.info.GetCapabilities()); err != nil {
		log.Error(err, "reporting the machine runtime's readiness")
	}
	// Only the check gates the instance reconciler: a stall does not, so
	// it keeps calling, and the first call that is answered clears the stall.
	network, volumes := h.pluginConns(plugins)
	h.eps.set(checkErr == nil, DeviceKinds(caps), network, volumes)
	if checkErr == nil {
		h.eps.setRuntime(caps)
	}
	if usableErr != nil {
		log.Info("the host's ERI endpoints are not usable", "reason", usableErr.Error())
		if checkErr == nil {
			// A stall: an answer ends it, also on a host without a VM.
			_, _ = h.listMachines(ctx)
		}
		return nil
	}
	renewErr := h.renew(ctx)
	// A host that is Lost has to settle too: only then does it let go of everything.
	if err := h.settle(ctx); err != nil {
		log.Error(err, "settling what only the journal knows of")
	}
	if err := renewErr; err != nil {
		if hostlease.RefusedLost(err) {
			log.Info("the host was declared lost while its Lease was not renewed: saying that it has returned", "reason", err.Error())
			if err := h.learnLoss(ctx); err != nil {
				log.Error(err, "reading the loss from the host's Lease")
			}
			return nil
		}
		log.Error(err, "renewing the host's lease")
		return nil
	}
	// The inventory is of the session the renewed Lease names.
	if err := h.report(ctx); err != nil {
		log.Error(err, "reporting the runtime inventory")
	}
	// A compaction raises the journal's generation; the next renewal names
	// it on the Lease.
	if h.journal.NeedsCompaction() {
		if err := h.compact(ctx); err != nil {
			log.Error(err, "compacting the operation journal")
		}
	}
	return nil
}

// checkJournal verifies the session's journal once, against the journal
// the host Lease names (design §4.19, "States on session start"), and
// compacts it, so what an earlier session left Pending is stored
// Uncertain. A journal that fails is reported by the inventory
// (InventoryComplete=False with its reason), and no call that needs a
// durable intent is made. A journal a failed write left broken is
// verified again.
func (h *heartbeat) checkJournal(ctx context.Context) error {
	if h.journalChecked && !h.journal.Broken() {
		return nil
	}
	lease := &coordinationv1.Lease{}
	err := h.client.Get(ctx, client.ObjectKey{Namespace: h.opts.LeaseNamespace, Name: h.opts.HostName}, lease)
	if client.IgnoreNotFound(err) != nil {
		return fmt.Errorf("reading the host Lease: %w", err)
	}
	h.journalChecked = true
	h.leaseJournal = lease.Annotations[AnnotationJournal]
	if err := h.journal.Verify(lease.Annotations[AnnotationJournal]); err != nil {
		return err
	}
	return h.compact(ctx)
}

// compact compacts the journal. If the grant copies cannot be read, it keeps the more.
func (h *heartbeat) compact(ctx context.Context) error {
	lctx, cancel := context.WithTimeout(ctx, h.opts.LeaseDuration/4)
	defer cancel()
	named, err := h.namedAttachments(lctx, client.MatchingLabels{runtimev1alpha1.LabelHost: h.opts.HostName})
	if err != nil {
		ctrl.LoggerFrom(ctx).Error(err, "compacting the operation journal without the host's grant copies")
	}
	return h.journal.Compact(named)
}

// migrationLabels returns the Host's migration labels for this beat, whose
// check returned caps, or checkErr. Only a check that passed changes them
// (see MigrationLabels): a failed one says nothing of the capability, and a
// probe that times out once must not take a host out of every live
// migration's reach. Until a check passed, the Host keeps the migration
// labels it shows, as an earlier run of the computelet left them.
func (h *heartbeat) migrationLabels(ctx context.Context, caps map[string]string, checkErr error) (map[string]string, error) {
	if checkErr == nil {
		h.migration, h.migrationKnown = MigrationLabels(caps), true
	}
	if h.migrationKnown {
		return maps.Clone(h.migration), nil
	}
	host := &runtimev1alpha1.Host{}
	if err := h.client.Get(ctx, client.ObjectKey{Name: h.opts.HostName}, host); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading host: %w", err)
	}
	kept := map[string]string{}
	for _, key := range []string{runtimev1alpha1.LabelLiveMigration, runtimev1alpha1.LabelMigrationGroup} {
		if v, ok := host.Labels[key]; ok {
			kept[key] = v
		}
	}
	return kept, nil
}

// checkPlugins returns the host's plugins and their conditions for this
// beat (see HostPlugins and HostVolumePlugins). They follow only a beat
// whose MachineRuntime check passed, whose device kinds the network plugins
// are narrowed to; before one did, the host has none.
func (h *heartbeat) checkPlugins(ctx context.Context, caps map[string]string, checkErr error) hostPlugins {
	if checkErr == nil {
		sockets, scanErr := h.sockets.scan()
		// Every socket is probed at once, each within the beat's budget: a
		// wedged one is not ready alone, and the beat still ends in time.
		probes := make([]PluginProbe, len(sockets))
		found := hostPlugins{sockets: make(map[string]*pluginSocket, len(sockets))}
		var wg sync.WaitGroup
		for i, s := range sockets {
			found.sockets[s.endpoint] = s
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(ctx, h.opts.ProbeTimeout)
				defer cancel()
				probes[i] = s.check(ctx)
			})
		}
		wg.Wait()
		probes = h.judge(ctx, probes, &found)
		if scanErr != nil {
			probes = append(probes, PluginProbe{Endpoint: h.opts.PluginDir, Err: scanErr})
		}
		found.network, found.networkReady = HostPlugins(probes, DeviceKinds(caps))
		found.volume, found.volumesReady = HostVolumePlugins(probes)
		for _, e := range h.journal.forgotten() {
			c := &found.networkReady
			if e.Key.Kind == AttachmentVolume {
				c = &found.volumesReady
			}
			forgot(c, &e)
		}
		h.plugins = found
	}
	if h.plugins.sockets == nil {
		unknown := metav1.Condition{Type: runtimev1alpha1.ConditionNetworkPluginsReady, Status: metav1.ConditionUnknown,
			Reason: runtimev1alpha1.ReasonEndpointsUnavailable, Message: "the plugins are checked once the MachineRuntime passes its check"}
		none := hostPlugins{networkReady: unknown, volumesReady: unknown}
		none.volumesReady.Type = runtimev1alpha1.ConditionVolumePluginsReady
		return none
	}
	return h.plugins
}

// judge is probes as the Host shows them (see probed): one that failed, though its endpoint
// still counts as ready, shows what that said last. So does a plugin whose socket is not in
// the directory, as while its pod restarts, unless the same plugin is at another socket now.
func (h *heartbeat) judge(ctx context.Context, probes []PluginProbe, found *hostPlugins) []PluginProbe {
	log := ctrl.LoggerFrom(ctx).WithName("heartbeat").WithValues("host", h.opts.HostName)
	if h.probedPlugins == nil {
		h.probedPlugins = map[string]*probed{}
	}
	found.missed = map[string]bool{}
	missed := func(endpoint string, p *probed, err error) PluginProbe {
		log.Info("a plugin failed its probe", "endpoint", endpoint, "plugin", p.info.GetProvider(), "failed", p.failed, "threshold", h.opts.ProbeFailureThreshold, "reason", err.Error())
		found.missed[endpoint] = true
		return PluginProbe{Endpoint: endpoint, Info: p.info}
	}
	for i, probe := range probes {
		p := h.probedPlugins[probe.Endpoint]
		if p == nil {
			p = &probed{}
			h.probedPlugins[probe.Endpoint] = p
		}
		p.socket = found.sockets[probe.Endpoint]
		if p.take(probe.Info, probe.Err, h.opts.ProbeFailureThreshold); probe.Err != nil && p.ready() {
			probes[i] = missed(probe.Endpoint, p, probe.Err)
		}
	}
	for _, endpoint := range slices.Sorted(maps.Keys(h.probedPlugins)) {
		if found.sockets[endpoint] != nil {
			continue
		}
		p := h.probedPlugins[endpoint]
		p.take(nil, errSocketGone, h.opts.ProbeFailureThreshold)
		if !p.ready() || slices.ContainsFunc(probes, func(o PluginProbe) bool { return o.Info.GetProvider() == p.info.GetProvider() }) {
			delete(h.probedPlugins, endpoint)
			continue
		}
		found.sockets[endpoint] = p.socket
		probes = append(probes, missed(endpoint, p, errSocketGone))
	}
	return probes
}

var errSocketGone = errors.New("its socket is gone")

// forgot adds to a Host's plugins condition that the plugin of e no longer knows it.
func forgot(c *metav1.Condition, e *JournalEntry) {
	why := fmt.Sprintf("%s: %v (plugin %s). %s", e.Key.describe(), errPluginForgot, e.Key.Plugin, forgottenWayOut)
	if c.Status == metav1.ConditionFalse {
		c.Message += "; " + why
		return
	}
	c.Status, c.Reason, c.Message = metav1.ConditionFalse, runtimev1alpha1.ReasonPluginStateLost, why
}

// pluginConns are the clients of plugins, by name, each of the session and
// bound to its plugin: nothing is called once the socket is another's. One that failed this
// beat's probe is not ready here, whatever the Host says: a call to it might get no answer,
// which holds its VM until somebody knows what it did, and the worker for as long.
func (h *heartbeat) pluginConns(plugins hostPlugins) (map[string]pluginConn, map[string]volumeConn) {
	network := make(map[string]pluginConn, len(plugins.network))
	for _, p := range plugins.network {
		network[p.Name] = pluginConn{name: p.Name, endpoint: p.Endpoint, kinds: slices.Clone(p.DeviceKinds), ready: p.Ready && !plugins.missed[p.Endpoint],
			client: networkpluginv1alpha1.NewNetworkPluginClient(h.eri.pluginConn(plugins.sockets[p.Endpoint], p.Name))}
	}
	volumes := make(map[string]volumeConn, len(plugins.volume))
	for _, p := range plugins.volume {
		p.Ready = p.Ready && !plugins.missed[p.Endpoint]
		volumes[p.Name] = volumeConn{HostVolumePlugin: p,
			client: volumepluginv1alpha1.NewVolumePluginClient(h.eri.pluginConn(plugins.sockets[p.Endpoint], p.Name))}
	}
	return network, volumes
}

// check probes and contract-checks the MachineRuntime, the one endpoint that
// gates the host (the plugins do not; see checkPlugins): it is the runtime that
// has the machines on record, if there are any. It returns its
// capabilities: the device kinds it consumes, and its live migration
// capability and group, which label the Host.
func (h *heartbeat) check(ctx context.Context) (caps map[string]string, err error) {
	ctx, cancel := context.WithTimeout(ctx, h.opts.ProbeTimeout)
	defer cancel()
	var info *identityv1alpha1.GetInfoResponse
	defer func() { h.probedRuntime.take(info, err, h.opts.ProbeFailureThreshold) }()
	info, probe, err := CheckEndpointInfo(ctx, h.runtime, machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName)
	if info != nil {
		// What it is comes before whether it is ready.
		if other := checkRuntimeInfo(info); other != nil {
			err = other
		} else if has := h.journal.Runtime(); has != "" && has != info.GetProvider() {
			err = notTheOne{otherRuntime(has, info.GetProvider())}
		}
	}
	if err != nil {
		return nil, fmt.Errorf("MachineRuntime endpoint: %w", err)
	}
	h.trust = probe.GetTrustNumber()
	return info.GetCapabilities(), nil
}

// listMachines asks the MachineRuntime for its machines. It is the call about the whole
// runtime whose timeouts count (see endpoints.stalled).
func (h *heartbeat) listMachines(ctx context.Context) (*machinev1alpha1.ListMachinesResponse, error) {
	callCtx, cancel := context.WithTimeout(ctx, h.opts.CallTimeout)
	defer cancel()
	resp, err := h.machines.ListMachines(callCtx, &machinev1alpha1.ListMachinesRequest{})
	switch {
	case ctx.Err() != nil: // says nothing about the runtime
	case errors.Is(callCtx.Err(), context.DeadlineExceeded):
		h.eps.listTimedOut()
	default:
		h.eps.answered()
	}
	return resp, err
}

// behind is why the host, whose migration labels are migration, takes nothing new, "" if it
// does: its runtime can migrate live, but does not have the CAs yet that the
// cell counts on (CellIdentity status.trustConfirmed). A migration from or to it
// could then be refused by the other host. The number that the cell counts on never
// goes down, so the last one read stands while it cannot be read.
func (h *heartbeat) behind(ctx context.Context, migration map[string]string) (string, error) {
	id := &runtimev1alpha1.CellIdentity{}
	switch err := h.reader.Get(ctx, client.ObjectKey{Name: runtimev1alpha1.CellIdentityName}, id); {
	case err == nil:
		h.cellTrust, h.cellTrustKnown = id.Status.TrustConfirmed, true
	case apierrors.IsNotFound(err): // the cell has not joined yet
	case !h.cellTrustKnown:
		return "", fmt.Errorf("reading which CAs the cell counts on: %w", err)
	}
	if migration[runtimev1alpha1.LabelLiveMigration] == "" || h.trust >= h.cellTrust {
		return "", nil
	}
	return fmt.Sprintf("the machine runtime has bundle %d of the CAs for live migration, and the cell is at %d: nothing new starts here, and nothing leaves live, until it has that one", h.trust, h.cellTrust), nil
}

// applyHost applies the Host, which the computelet owns and so creates by apply,
// with migration's labels added to its own (see MigrationLabels), gives it a
// generation of the present boot (see ensureGeneration), then applies its
// status: its Ready, NetworkPluginsReady and VolumePluginsReady conditions,
// its storage addresses (see storageAddresses) and its plugins (see
// checkPlugins), the whole status the computelet owns, in one apply, so an
// address or plugin it no longer reports goes. A volume plugin that names no
// driver is not listed. Each condition keeps its lastTransitionTime while its
// status holds, so an unchanged beat changes nothing, though it still sends
// both applies, each a no-op. The migration labels follow every check that passes (see
// migrationLabels): one the MachineRuntime no longer reports goes, as the
// apply leaves it out.
func (h *heartbeat) applyHost(ctx context.Context, ready metav1.Condition, migration map[string]string, addresses []string, plugins hostPlugins) error {
	labels := h.opts.hostLabels()
	maps.Copy(labels, migration)
	host := runtimeac.Host(h.opts.HostName).
		WithLabels(labels).
		WithSpec(runtimeac.HostSpec().WithResources(h.opts.Resources.DeepCopy()))
	if err := h.client.Apply(ctx, host, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("applying host: %w", err)
	}
	// Nothing but the computelet adds live-migration=true (design §4.24):
	// one another manager set, which the apply leaves alone, goes once a
	// check showed the runtime lacks the protocol.
	if _, ours := labels[runtimev1alpha1.LabelLiveMigration]; h.migrationKnown && !ours && host.Labels[runtimev1alpha1.LabelLiveMigration] != "" {
		patch := fmt.Appendf(nil, `{"metadata":{"labels":{%q:null}}}`, runtimev1alpha1.LabelLiveMigration)
		if err := h.client.Patch(ctx, &runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.opts.HostName}},
			client.RawPatch(types.MergePatchType, patch), client.FieldOwner(FieldManager)); err != nil {
			return fmt.Errorf("removing a live-migration label the host's MachineRuntime does not support: %w", err)
		}
	}
	if host.UID != nil {
		if h.hostUID != "" && *host.UID != h.hostUID {
			// One session serves exactly one incarnation (design §4.19).
			return fmt.Errorf("%w: host %s is now incarnation %s, this session served %s", ErrHostReplaced, h.opts.HostName, *host.UID, h.hostUID)
		}
		h.hostUID = *host.UID
		h.journal.SetHostUID(string(h.hostUID))
	}
	if err := h.ensureGeneration(ctx, host); err != nil {
		return err
	}
	if ready.Status == metav1.ConditionTrue && h.eps.Ended() {
		ready.Status, ready.Reason = metav1.ConditionFalse, runtimev1alpha1.ReasonHostGenerationEnded
		ready.Message = fmt.Sprintf("generation %s of the host has ended: nothing new starts here until the host has let go of everything it got under it", h.eps.Generation())
		if h.held != "" {
			ready.Message += ". It still has " + h.held
		}
	}
	if ready.Status != h.readyStatus {
		h.readyStatus, h.readySince = ready.Status, metav1.Now()
	}
	var generation int64
	if host.Generation != nil {
		generation = *host.Generation
	}
	condition := func(c metav1.Condition, since metav1.Time) *metav1ac.ConditionApplyConfiguration {
		return metav1ac.Condition().
			WithType(c.Type).
			WithStatus(c.Status).
			WithReason(c.Reason).
			WithMessage(c.Message).
			WithObservedGeneration(generation).
			WithLastTransitionTime(since)
	}
	status := runtimeac.Host(h.opts.HostName).
		WithStatus(runtimeac.HostStatus().WithConditions(
			condition(ready, h.readySince),
			condition(plugins.networkReady, h.networkReady.of(plugins.networkReady)),
			condition(plugins.volumesReady, h.volumesReady.of(plugins.volumesReady))))
	if len(addresses) > 0 {
		status.Status.WithAddresses(addresses...)
	}
	if h.opts.ConsoleAddress != "" {
		status.Status.WithConsoleAddress(h.opts.ConsoleAddress)
	}
	if h.trust > 0 {
		status.Status.WithTrustNumber(h.trust)
	}
	for _, p := range plugins.network {
		status.Status.WithNetworkPlugins(NetworkPluginStatus(p))
	}
	for _, p := range plugins.volume {
		if len(p.Drivers) > 0 {
			status.Status.WithVolumePlugins(VolumePluginStatus(p))
		}
	}
	if host.UID != nil {
		status.WithUID(*host.UID)
	}
	if err := h.client.Status().Apply(ctx, status, client.FieldOwner(FieldManager), client.ForceOwnership); err != nil {
		return fmt.Errorf("applying host status: %w", err)
	}
	return nil
}

// renew applies the Host's Lease, renewed now, held by the Host's current
// incarnation and this session. The computelet owns the Lease and creates
// it by apply.
func (h *heartbeat) renew(ctx context.Context) error {
	if h.hostUID == "" || h.eps.Generation() == "" {
		return errors.New("the Host's UID and generation are not known yet")
	}
	if h.session == "" {
		h.session = hostlease.NewSession()
	}
	lease := coordinationv1ac.Lease(h.opts.HostName, h.opts.LeaseNamespace).
		WithAnnotations(h.leaseAnnotations()).
		WithSpec(coordinationv1ac.LeaseSpec().
			WithHolderIdentity(hostlease.Holder(h.hostUID, h.session)).
			WithLeaseDurationSeconds(leaseSeconds(h.opts.LeaseDuration)).
			WithRenewTime(metav1.NewMicroTime(time.Now())))
	return h.client.Apply(ctx, lease, client.FieldOwner(FieldManager), client.ForceOwnership)
}

// leaseSeconds is a Lease duration in whole seconds, rounded up and at least
// one, so the Lease never claims less time than the heartbeat relies on.
func leaseSeconds(d time.Duration) int32 {
	secs := int64(d / time.Second)
	if d%time.Second > 0 {
		secs++
	}
	return int32(min(max(secs, 1), math.MaxInt32))
}

// ErrHostReplaced: the Host's UID changed, so this computelet session ends
// (design §4.19): it served the incarnation before.
var ErrHostReplaced = errors.New("the Host was replaced")

// learnLoss reads which loss the cell refuses the Lease's renewal for: the marker
// that the hostwatch left there (hostlease.CauseLost). The next beat repeats it on the
// Host.
func (h *heartbeat) learnLoss(ctx context.Context) error {
	lease := &coordinationv1.Lease{}
	if err := h.client.Get(ctx, client.ObjectKey{Namespace: h.opts.LeaseNamespace, Name: h.opts.HostName}, lease); err != nil {
		return err
	}
	h.loss = lease.Annotations[runtimev1alpha1.AnnotationLost]
	return nil
}

// leaseAnnotations are the host Lease's annotations the computelet owns:
// the journal it keeps (AnnotationJournal), once verified and on disk;
// until then, the journal the Lease named, unchanged: a host never removes
// it, and a lost journal stays named (JournalMissing) until a cell admin
// removes the annotation.
func (h *heartbeat) leaseAnnotations() map[string]string {
	a := h.journal.Annotation()
	if a == "" {
		a = h.leaseJournal
	}
	if a == "" {
		return nil
	}
	return map[string]string{AnnotationJournal: a}
}
