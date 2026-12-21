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

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	runtimeac "github.com/ectobase/ectobase/client-go/applyconfigurations/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	networkpluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkplugin/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/internal/hostlease"
)

// stalledAfter is how many ERI calls of the instance reconciler must time out
// in a row before the heartbeat reports the host's endpoints unusable.
const stalledAfter = 3

// The host's endpoints, as stalled names them.
const (
	endpointMachineRuntime = "MachineRuntime"
	endpointNetworkPlugin  = "NetworkPlugin"
	endpointVolumePlugin   = "VolumePlugin"
)

// endpoints is what the heartbeat last learned about the host's ERI
// endpoints, and how the instance reconciler's calls to them fared.
type endpoints struct {
	mu          sync.RWMutex
	ready       bool
	deviceKinds []corev1alpha1.DeviceKind
	// plugins are the network plugins the host serves, by name (see
	// HostPlugins).
	plugins map[string]pluginConn
	// timeouts counts, per endpoint, the instance reconciler's ERI calls that
	// timed out since the last one that returned.
	timeouts map[string]timeouts
	// liveKnown: a check of the MachineRuntime passed; liveMissing are the
	// live-migration capabilities the last one lacked (see setRuntime).
	liveKnown   bool
	liveMissing []string
}

// timeouts are an endpoint's ERI calls that timed out in a row, and when the
// last one did.
type timeouts struct {
	n    int
	last time.Time
}

// called records how an ERI call of the instance reconciler to endpoint
// ended: timedOut if its own deadline expired. Any other end, an error
// included, shows the endpoint answers.
func (e *endpoints) called(endpoint string, timedOut bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if !timedOut {
		delete(e.timeouts, endpoint)
		return
	}
	if e.timeouts == nil {
		e.timeouts = map[string]timeouts{}
	}
	t := e.timeouts[endpoint]
	e.timeouts[endpoint] = timeouts{n: t.n + 1, last: time.Now()}
}

// stalled returns an error while the last stalledAfter ERI calls of the
// instance reconciler to one endpoint have all timed out, the last of them
// within ttl before now. A probe can pass while every real call hangs; the
// heartbeat then reports the host not Ready and stops renewing its Lease.
// The reconciler keeps calling, so the first call to that endpoint that
// returns clears the stall. So does ttl passing without another timeout: a
// host that is not Ready gets no new instances, and might make no more calls
// that could clear it.
func (e *endpoints) stalled(now time.Time, ttl time.Duration) error {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, endpoint := range slices.Sorted(maps.Keys(e.timeouts)) {
		if t := e.timeouts[endpoint]; t.n >= stalledAfter && now.Sub(t.last) < ttl {
			return fmt.Errorf("%s endpoint: the last %d ERI calls timed out", endpoint, t.n)
		}
	}
	return nil
}

// set records a beat's outcome, all under one lock, so the instance
// reconciler never sees the host ready without its plugins: ready, the
// device kinds the MachineRuntime consumes, and the network plugins the host
// serves, by name. A beat that is not ready sets only that, and keeps the
// kinds and plugins the last ready one found: a pass that read the host
// ready just before still finds them, and does not take every plugin for
// gone over a beat that failed to reach the apiserver.
func (e *endpoints) set(ready bool, kinds []corev1alpha1.DeviceKind, plugins map[string]pluginConn) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.ready = ready
	if ready {
		e.deviceKinds, e.plugins = kinds, plugins
	}
}

// notReady records a beat that failed before it learned the host's kinds
// and plugins (see set).
func (e *endpoints) notReady() { e.set(false, nil, nil) }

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

// pluginConn is a network plugin the host serves: its socket, the client
// of its NetworkPlugin service, and the device kinds the host realizes
// through it.
type pluginConn struct {
	name, endpoint string
	kinds          []corev1alpha1.DeviceKind
	client         networkpluginv1alpha1.NetworkPluginClient
}

// eriEndpoint names it for stalled.
func (p pluginConn) eriEndpoint() string { return endpointNetworkPlugin + "/" + p.name }

// Plugin returns the network plugin name, if the host serves it.
func (e *endpoints) Plugin(name string) (pluginConn, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	p, ok := e.plugins[name]
	return p, ok
}

// heartbeat registers the Host and keeps it current. Every beat (a quarter of
// the Lease duration) it:
//   - checks every endpoint
//   - applies the Host, its Ready condition, its storage addresses and its
//     network plugins with their NetworkPluginsReady condition
//   - renews the Lease, but only while the endpoints are usable: they pass
//     their check, and the instance reconciler's calls are not stalled
//
// A host whose endpoints fail therefore goes stale, and the host scheduler
// stops binding instances to it.
//
// The network plugins are treated two ways. A plugin socket that fails its
// probe or contract check only sets NetworkPluginsReady and drops that
// plugin: the host stays Ready for its other plugins and keeps its running
// machines. A plugin whose real calls keep timing out (see
// endpoints.stalled) takes the whole host down with its Lease, because the
// instance reconciler has a single worker: every call to the wedged socket
// holds it for the call timeout, so every instance of the host, whatever
// its plugins, is reconciled that much later, and no new instance should
// be bound there until the stall clears.
type heartbeat struct {
	client client.Client
	opts   Options
	eps    *endpoints

	// session is this process's computelet session, chosen at start, and
	// hostUID the Host incarnation its last apply answered with: the host
	// Lease is held by <hostUID>/<session> (cell allocation and fencing
	// design §4.21), evidence only for that incarnation.
	session string
	hostUID types.UID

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

	// machines is the MachineRuntime the inventory lists (report);
	// sequence numbers this session's reports, reported is the last one
	// written.
	machines machinev1alpha1.MachineRuntimeClient
	sequence int64
	reported *inventoryReport

	// readyStatus is the Host's Ready status, and readySince when it took it.
	readyStatus metav1.ConditionStatus
	readySince  metav1.Time

	// migration are the Host's migration labels as the last check that
	// passed computed them (see MigrationLabels); known once one passed.
	migration      map[string]string
	migrationKnown bool

	// detect lists the host's interface addresses (net.InterfaceAddrs when
	// nil), and detected are the storage addresses it last gave, used while
	// Options.StorageAddresses is empty (see storageAddresses).
	detect   func() ([]net.Addr, error)
	detected []string

	// clients are the NetworkPlugin clients, by socket (Options.NetworkPlugins).
	clients map[string]networkpluginv1alpha1.NetworkPluginClient
	// plugins and pluginsReady are what the last beat whose MachineRuntime
	// check passed found of the network plugin sockets (see networkPlugins);
	// known once one did. pluginsStatus is NetworkPluginsReady's status, and
	// pluginsSince when it took it.
	plugins       []HostPlugin
	pluginsReady  metav1.Condition
	pluginsKnown  bool
	pluginsStatus metav1.ConditionStatus
	pluginsSince  metav1.Time
}

// Start beats until ctx is done, or until the session's tenure ends: the
// Host's UID changes (ErrHostReplaced), or the cell refuses its Lease
// renewal because the hostwatch marked the Lease lost for its incarnation
// (ErrHostLost, design §4.21). Then the session ends (design §4.19): no new
// ERI call is made, the calls in flight are waited for and their outcomes
// recorded, and Start returns the error, which stops the computelet. Its
// supervisor starts a new session: for the new incarnation, or, after a
// loss, one whose renewals the cell refuses as well until a cell admin puts
// the incarnation back in service.
func (h *heartbeat) Start(ctx context.Context) error {
	ticker := time.NewTicker(h.opts.LeaseDuration / 4)
	defer ticker.Stop()
	for {
		if err := h.beat(ctx); errors.Is(err, ErrHostReplaced) || errors.Is(err, ErrHostLost) {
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
// is no longer the one this session serves, and ErrHostLost once the cell
// refuses its renewal because the Lease is marked lost for its
// incarnation; nothing else ends a beat in error (each failure is logged, and the next beat tries again).
func (h *heartbeat) beat(ctx context.Context) error {
	log := ctrl.LoggerFrom(ctx).WithName("heartbeat").WithValues("host", h.opts.HostName)
	caps, checkErr := h.check(ctx)
	usableErr := checkErr
	if usableErr == nil {
		usableErr = h.eps.stalled(time.Now(), h.opts.LeaseDuration)
	}
	migration, err := h.migrationLabels(ctx, caps, checkErr)
	if err != nil {
		h.eps.notReady()
		log.Error(err, "reading the host's migration labels")
		return nil
	}
	addresses, err := h.storageAddresses()
	if err != nil {
		log.Error(err, "keeping the host's last detected addresses")
	}
	plugins, pluginsReady := h.networkPlugins(ctx, caps, checkErr)
	if err := h.applyHost(ctx, HostReady(usableErr), migration, addresses, plugins, pluginsReady); err != nil {
		h.eps.notReady()
		if errors.Is(err, ErrHostReplaced) {
			return err
		}
		log.Error(err, "registering the host")
		return nil
	}
	if err := h.applyRuntimeReport(ctx, HostReady(usableErr), caps); err != nil {
		log.Error(err, "reporting the machine runtime's readiness")
	}
	// Only the check gates the instance reconciler: stalled calls do not, so
	// it keeps calling, and the first call that returns clears the stall.
	h.eps.set(checkErr == nil, DeviceKinds(caps), h.pluginConns(plugins))
	if checkErr == nil {
		h.eps.setRuntime(caps)
	}
	if err := h.checkJournal(ctx); err != nil {
		log.Error(err, "verifying the operation journal against the host Lease")
	}
	if usableErr != nil {
		log.Info("the host's ERI endpoints are not usable", "reason", usableErr.Error())
		return nil
	}
	if err := h.renew(ctx); err != nil {
		if hostlease.RefusedLost(err) {
			h.eps.notReady()
			return fmt.Errorf("%w: %w", ErrHostLost, err)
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
		if err := h.journal.Compact(); err != nil {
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
	return h.journal.Compact()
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

// networkPlugins returns the host's plugins and its NetworkPluginsReady
// condition for this beat (see HostPlugins). They follow only a beat
// whose MachineRuntime check passed, whose device kinds they are narrowed
// to; before one did, the host serves none.
func (h *heartbeat) networkPlugins(ctx context.Context, caps map[string]string, checkErr error) ([]HostPlugin, metav1.Condition) {
	if checkErr == nil {
		// Every socket is probed at once, each within the beat's budget: a
		// wedged one is left out alone, and the beat still ends in time.
		probes := make([]PluginProbe, len(h.opts.NetworkPlugins))
		var wg sync.WaitGroup
		for i, ep := range h.opts.NetworkPlugins {
			wg.Go(func() {
				ctx, cancel := context.WithTimeout(ctx, h.opts.LeaseDuration/4)
				defer cancel()
				p := PluginProbe{Endpoint: ep.Endpoint}
				info, err := CheckEndpointInfo(ctx, ep.Conn, networkpluginv1alpha1.NetworkPlugin_ServiceDesc.ServiceName)
				if err == nil {
					p.Plugin, err = capability.ParsePlugin(info)
				}
				p.Err = err
				probes[i] = p
			})
		}
		wg.Wait()
		h.plugins, h.pluginsReady = HostPlugins(probes, DeviceKinds(caps))
		h.pluginsKnown = true
	}
	if !h.pluginsKnown {
		return nil, metav1.Condition{Type: runtimev1alpha1.ConditionNetworkPluginsReady, Status: metav1.ConditionUnknown,
			Reason: runtimev1alpha1.ReasonEndpointsUnavailable, Message: "the network plugins are checked once the MachineRuntime passes its check"}
	}
	return h.plugins, h.pluginsReady
}

// pluginConns are plugins with their sockets' clients, by name.
func (h *heartbeat) pluginConns(plugins []HostPlugin) map[string]pluginConn {
	conns := make(map[string]pluginConn, len(plugins))
	for _, p := range plugins {
		conns[p.Name] = pluginConn{name: p.Name, endpoint: p.Endpoint, kinds: slices.Clone(p.DeviceKinds), client: h.clients[p.Endpoint]}
	}
	return conns
}

// check probes and contract-checks the MachineRuntime and the VolumePlugin,
// the endpoints that gate the host (the network plugin sockets do not; see
// networkPlugins), and returns the MachineRuntime's capabilities: the device kinds it consumes, and its live
// migration capability and group, which label the Host.
func (h *heartbeat) check(ctx context.Context) (map[string]string, error) {
	ctx, cancel := context.WithTimeout(ctx, h.opts.LeaseDuration/4)
	defer cancel()
	caps, err := CheckEndpoint(ctx, h.opts.MachineRuntime, machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName)
	if err != nil {
		return nil, fmt.Errorf("MachineRuntime endpoint: %w", err)
	}
	if h.opts.VolumePlugin != nil {
		if _, err := CheckEndpoint(ctx, h.opts.VolumePlugin, volumepluginv1alpha1.VolumePlugin_ServiceDesc.ServiceName); err != nil {
			return nil, fmt.Errorf("VolumePlugin endpoint: %w", err)
		}
	}
	return caps, nil
}

// applyHost applies the Host, which the computelet owns and so creates by apply,
// with migration's labels added to its own (see MigrationLabels), then its
// status: its Ready and NetworkPluginsReady conditions, its storage addresses
// (see storageAddresses) and its network plugins (see networkPlugins), the
// whole status the computelet owns, in one apply, so an address or plugin it no
// longer reports goes. Each condition keeps its lastTransitionTime while its
// status holds, so an unchanged beat changes nothing, though it still sends
// both applies, each a no-op. The migration labels follow every check that passes (see
// migrationLabels): one the MachineRuntime no longer reports goes, as the
// apply leaves it out.
func (h *heartbeat) applyHost(ctx context.Context, ready metav1.Condition, migration map[string]string, addresses []string, plugins []HostPlugin, pluginsReady metav1.Condition) error {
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
	if ready.Status != h.readyStatus {
		h.readyStatus, h.readySince = ready.Status, metav1.Now()
	}
	if pluginsReady.Status != h.pluginsStatus {
		h.pluginsStatus, h.pluginsSince = pluginsReady.Status, metav1.Now()
	}
	var generation int64
	if host.Generation != nil {
		generation = *host.Generation
	}
	status := runtimeac.Host(h.opts.HostName).
		WithStatus(runtimeac.HostStatus().WithConditions(metav1ac.Condition().
			WithType(ready.Type).
			WithStatus(ready.Status).
			WithReason(ready.Reason).
			WithMessage(ready.Message).
			WithObservedGeneration(generation).
			WithLastTransitionTime(h.readySince), metav1ac.Condition().
			WithType(pluginsReady.Type).
			WithStatus(pluginsReady.Status).
			WithReason(pluginsReady.Reason).
			WithMessage(pluginsReady.Message).
			WithObservedGeneration(generation).
			WithLastTransitionTime(h.pluginsSince)))
	if len(addresses) > 0 {
		status.Status.WithAddresses(addresses...)
	}
	for _, p := range plugins {
		status.Status.WithNetworkPlugins(NetworkPluginStatus(p))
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
	if h.hostUID == "" {
		return errors.New("the Host's UID is not known yet")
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

// ErrHostLost: the cell refused the host Lease's renewal because the
// hostwatch marked the Lease lost for this session's incarnation (design
// §4.21, hostlease.CauseLost): the incarnation was declared lost, so this
// session ends, as on ErrHostReplaced. A refusal for any other reason is
// retried at the next beat.
var ErrHostLost = errors.New("the host was declared lost")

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

// pluginName returns the name of the network plugin the socket endpoint
// serves, as the last ready beat found it (the endpoint itself until then):
// a journal key names the plugin.
func (e *endpoints) pluginName(endpoint string) func() string {
	return func() string {
		e.mu.RLock()
		defer e.mu.RUnlock()
		for name, p := range e.plugins {
			if p.endpoint == endpoint {
				return name
			}
		}
		return endpoint
	}
}
