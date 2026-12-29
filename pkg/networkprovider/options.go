// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package networkprovider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/internal/informer"
	"github.com/ectobase/ectobase/pkg/manageroptions"
	"github.com/ectobase/ectobase/pkg/providercell"
)

const (
	// DefaultResyncInterval is how often the endpoint is checked and each
	// Ready grant committed again, and how soon a conflicting grant, or one
	// held by another finalizer, is looked at again.
	DefaultResyncInterval = 10 * time.Second
	// DefaultCallTimeout bounds every ERI call.
	DefaultCallTimeout = 30 * time.Second
	// DefaultLeaderElectionNamespace holds the leader-election Lease in central.
	DefaultLeaderElectionNamespace = "ectobase-system"
)

// Hooks are what a network provider implements: where a grant can live, what
// it allocates for one, and how it frees that. Each is given the central
// NetworkAttachment, and must not change it. Calls for different grants may come at the same
// time, also for one interface.
type Hooks interface {
	// Constrain decides where the grant can live: the cells, as selectors
	// over ComputeCell labels (none means any cell), and whether it can be
	// held from two hosts at once, as a live migration needs. It is called
	// on every pass while the grant is not placed.
	Constrain(ctx context.Context, grant *runtimev1alpha1.NetworkAttachment) (allowedTopology []metav1.LabelSelector, liveMigration bool, err error)
	// Prepare allocates what the grant needs once it is placed (its cellRef
	// is set), and returns its opaque status.context, which the computelet
	// hands to NetworkPlugin.Attach and the library to NetworkRuntime.Commit.
	// It must be idempotent per grant UID: a pass that could not record its
	// answer calls it again.
	Prepare(ctx context.Context, grant *runtimev1alpha1.NetworkAttachment) ([]byte, error)
	// Release frees what Prepare allocated for this grant, once it is
	// withdrawn and goes. It must be idempotent too. It runs per grant,
	// while other grants of the same subject may still be live: a live
	// migration's source and target are two grants of one interface, and
	// a provider that gives both the same allocation (one MAC and IP, as
	// the guest keeps them) must reference-count it, and free it only with
	// the last grant that holds it.
	Release(ctx context.Context, grant *runtimev1alpha1.NetworkAttachment) error
}

// ErrNotPrepared marks an error of Prepare that is for the user: it says what
// the attachment waits for, such as another Machine that still has the
// interface. The grant shows it (Ready=False/AttachmentNotPrepared), and so
// does the Machine (NetworkReady). Prepare is called again with backoff.
//
// The text names what is in the way, and stays the same while that does: a
// text that changes with each call, by a time or a port, defeats the backoff.
var ErrNotPrepared = errors.New("not prepared")

// A hook error wrapping computelet.ErrInvalid holds the grant
// (Ready=False/Invalid) until its generation changes. Any other is retried
// with backoff, and shown only if it wraps ErrNotPrepared.

// Options configure one networkprovider, the agent of one network plugin.
type Options struct {
	// Plugin is the network plugin served: the runtime.ectobase.dev/provider
	// label (spec.pluginRef.name) of its NetworkAttachments, its Fence enforcer
	// name, and its provider Lease. Required.
	Plugin string
	// Hooks are the provider's. Required.
	Hooks Hooks
	// Config reaches central. Required.
	Config *rest.Config
	// NetworkRuntime is the backend's NetworkRuntime endpoint, which also
	// serves Identity. Required.
	NetworkRuntime grpc.ClientConnInterface
	// ResyncInterval: see DefaultResyncInterval.
	ResyncInterval time.Duration
	// CallTimeout bounds every ERI call. Default DefaultCallTimeout.
	CallTimeout time.Duration
	// DisableLeaderElection turns off leader election, which is on by
	// default: one networkprovider is active per plugin.
	DisableLeaderElection bool
	// LeaderElectionNamespace holds the leader-election Lease. Default
	// DefaultLeaderElectionNamespace.
	LeaderElectionNamespace string
	// ProviderLeaseNamespace holds the provider Lease
	// (runtimev1alpha1.ProviderLeaseName of the plugin served), renewed while
	// this networkprovider leads: central reports grants of a plugin without a
	// live one NoProvider, and takes its reports for stale. It must equal
	// central's --provider-lease-namespace, where the controller manager
	// looks for the Lease. Default
	// runtimev1alpha1.DefaultProviderLeaseNamespace. RBAC: get, create,
	// update, patch of that Lease, by its name.
	ProviderLeaseNamespace string
	// MetricsBindAddress is where the networkprovider serves metrics; "0" or
	// empty disables them.
	MetricsBindAddress string
	// Cells are the cells the networkprovider finds in central and serves directly: the
	// grants and Fences of a cell's own executions, from the cell's API, also while
	// central is unreachable. In each it elects a leader and renews a provider
	// Lease, as in central, in the namespace ectobase-election. No hook is
	// called for them. Default: nil, and everything goes over central.
	Cells *providercell.Cells
}

// complete validates o and fills in its defaults.
func (o *Options) complete() error {
	var missing []string
	if o.Plugin == "" {
		missing = append(missing, "Plugin")
	}
	if o.Hooks == nil {
		missing = append(missing, "Hooks")
	}
	if o.Config == nil {
		missing = append(missing, "Config")
	}
	if o.NetworkRuntime == nil {
		missing = append(missing, "NetworkRuntime")
	}
	if len(missing) > 0 {
		return fmt.Errorf("networkprovider options: %s required", strings.Join(missing, ", "))
	}
	if err := capability.ValidName(o.Plugin); err != nil {
		return fmt.Errorf("networkprovider options: Plugin: %w", err)
	}
	if o.CallTimeout < 0 {
		return errors.New("networkprovider options: CallTimeout must not be negative")
	}
	if o.CallTimeout == 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	if o.ResyncInterval <= 0 {
		o.ResyncInterval = DefaultResyncInterval
	}
	if o.LeaderElectionNamespace == "" {
		o.LeaderElectionNamespace = DefaultLeaderElectionNamespace
	}
	if o.ProviderLeaseNamespace == "" {
		o.ProviderLeaseNamespace = runtimev1alpha1.DefaultProviderLeaseNamespace
	}
	if o.MetricsBindAddress == "" {
		o.MetricsBindAddress = "0"
	}
	return nil
}

// electionID is the name of the leader-election Lease, in central and in every
// cell.
func (o *Options) electionID() string {
	return "networkprovider-" + o.Plugin + ".runtime.ectobase.dev"
}

// managerOptions are the options of the manager that serves central. Its cache
// holds the NetworkAttachments of its plugin, and every Fence: Fences are few.
func (o *Options) managerOptions(ctx context.Context, scheme *runtime.Scheme) ctrl.Options {
	ofPlugin := labels.SelectorFromSet(labels.Set{runtimev1alpha1.LabelProvider: o.Plugin})
	return manageroptions.WaitForServer(ctx, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: o.MetricsBindAddress},
		// Several networkproviders may run in one process: tests, and
		// providers that serve more than one plugin.
		Controller:                    config.Controller{SkipNameValidation: ptr.To(true)},
		LeaderElection:                !o.DisableLeaderElection,
		LeaderElectionID:              o.electionID(),
		LeaderElectionNamespace:       o.LeaderElectionNamespace,
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{NewInformer: informer.Of("central"), ByObject: map[client.Object]cache.ByObject{
			&runtimev1alpha1.NetworkAttachment{}: {Label: ofPlugin},
			// The plugin's reports, which central labels with it (design §4.26).
			&runtimev1alpha1.HostProviderStatus{}: {Label: ofPlugin},
			// Read only with Cells.
			&computev1alpha1.ComputeCell{}: providercell.ByObject(),
		}},
	})
}
