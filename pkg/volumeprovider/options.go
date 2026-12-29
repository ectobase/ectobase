// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package volumeprovider

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"google.golang.org/grpc"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/config"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"
	"github.com/ectobase/ectobase/internal/informer"
	"github.com/ectobase/ectobase/pkg/manageroptions"
	"github.com/ectobase/ectobase/pkg/providercell"
)

const (
	// DefaultResyncInterval is how often the pool's endpoint is checked and
	// its status reported, and how soon a conflicting Volume or grant, or a
	// Volume waiting for its grants to go, is looked at again.
	DefaultResyncInterval = 10 * time.Second
	// DefaultGrantRefreshInterval is the shortest wait before a periodic
	// check of an active grant whose host was authorized.
	DefaultGrantRefreshInterval = 5 * time.Minute
	// DefaultCallTimeout bounds every ERI call.
	DefaultCallTimeout = 30 * time.Second
	// DefaultHandoverDeadline is Options.HandoverDeadline's default.
	DefaultHandoverDeadline = lifecycle.HandoverDeadline
	// DefaultLeaderElectionNamespace holds the leader-election Lease in central.
	DefaultLeaderElectionNamespace = "ectobase-system"
)

// Options configure one volumeprovider, the agent of one VolumePool.
type Options struct {
	// Pool names the VolumePool, and the storage.ectobase.dev/volume-pool
	// label value of the Volumes and VolumeAttachments placed on it. A DNS label.
	Pool string
	// Labels are the pool's topology labels.
	Labels map[string]string
	// ReachableFrom selects, over ComputeCell labels, the cells from which the
	// pool's volumes can be attached. Default: every cell.
	ReachableFrom *metav1.LabelSelector
	// Provisioner selects the classes the pool serves: every VolumeClass whose
	// provisioner equals it.
	Provisioner string
	// Capacity is the pool's total size. The ERI has no capacity RPC.
	Capacity resource.Quantity
	// Config reaches central.
	Config *rest.Config
	// VolumeRuntime is the backend's VolumeRuntime endpoint, which also serves
	// Identity. Required.
	VolumeRuntime grpc.ClientConnInterface
	// ResyncInterval: see DefaultResyncInterval.
	ResyncInterval time.Duration
	// GrantRefreshInterval is how often a cell repeats Publish and
	// AuthorizeHost for a healthy active grant, plus up to 20 percent
	// jitter. Events can bring the check forward. Zero uses
	// DefaultGrantRefreshInterval.
	GrantRefreshInterval time.Duration
	// CallTimeout bounds every ERI call. Default DefaultCallTimeout.
	CallTimeout time.Duration
	// HandoverDeadline is how long a live migration's target waits for the
	// source's host to let go of the volume, from the last disk of the VM that the
	// host let go of, and before the first from when the volumeprovider saw the
	// migration committed. Then the source is fenced. The guest stands still
	// meanwhile; no safety depends on it. Default DefaultHandoverDeadline.
	HandoverDeadline time.Duration
	// DisableLeaderElection turns off leader election, which is on by default:
	// one volumeprovider is active per pool.
	DisableLeaderElection bool
	// LeaderElectionNamespace holds the leader-election Lease. Default
	// DefaultLeaderElectionNamespace.
	LeaderElectionNamespace string
	// ProviderLeaseNamespace holds the provider Lease
	// (runtimev1alpha1.VolumeProviderLeaseName of the pool), renewed while
	// this volumeprovider leads. It must equal central's
	// --provider-lease-namespace: central takes the reports of a provider
	// without a live one for stale. Default
	// runtimev1alpha1.DefaultProviderLeaseNamespace. RBAC: get, create,
	// update, patch of that Lease, by its name.
	ProviderLeaseNamespace string
	// MetricsBindAddress is where the volumeprovider serves metrics; "0" or
	// empty disables them.
	MetricsBindAddress string
	// Cells are the cells the volumeprovider finds in central and serves directly: the
	// grants and Fences of a cell's own executions, from the cell's API, also while
	// central is unreachable. In each it elects a leader and renews a provider
	// Lease, as in central, in the namespace ectobase-election. Default: nil, and
	// everything goes over central.
	Cells *providercell.Cells
}

// complete validates o and fills in its defaults.
func (o *Options) complete() error {
	var missing []string
	if o.Pool == "" {
		missing = append(missing, "Pool")
	}
	if o.Provisioner == "" {
		missing = append(missing, "Provisioner")
	}
	if o.Config == nil {
		missing = append(missing, "Config")
	}
	if o.VolumeRuntime == nil {
		missing = append(missing, "VolumeRuntime")
	}
	if len(missing) > 0 {
		return fmt.Errorf("volumeprovider options: %s required", strings.Join(missing, ", "))
	}
	if msgs := validation.IsDNS1123Label(o.Pool); len(msgs) > 0 {
		return fmt.Errorf("volumeprovider options: Pool %q: %s", o.Pool, strings.Join(msgs, "; "))
	}
	if o.Capacity.Sign() <= 0 {
		return errors.New("volumeprovider options: Capacity must be positive")
	}
	if o.CallTimeout < 0 {
		return errors.New("volumeprovider options: CallTimeout must not be negative")
	}
	if o.CallTimeout == 0 {
		o.CallTimeout = DefaultCallTimeout
	}
	if o.HandoverDeadline < 0 {
		return errors.New("volumeprovider options: HandoverDeadline must not be negative")
	}
	if o.HandoverDeadline == 0 {
		o.HandoverDeadline = DefaultHandoverDeadline
	}
	if o.ResyncInterval <= 0 {
		o.ResyncInterval = DefaultResyncInterval
	}
	if o.GrantRefreshInterval < 0 {
		return errors.New("volumeprovider options: GrantRefreshInterval must not be negative")
	}
	if o.GrantRefreshInterval == 0 {
		o.GrantRefreshInterval = DefaultGrantRefreshInterval
	}
	if o.ReachableFrom == nil {
		o.ReachableFrom = &metav1.LabelSelector{}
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
	return "volumeprovider-" + o.Pool + ".storage.ectobase.dev"
}

// managerOptions are the options of the manager that serves central. Its cache
// holds the Volumes and VolumeAttachments labelled with the pool, and every
// VolumeClass and VolumePool.
func (o *Options) managerOptions(ctx context.Context, scheme *runtime.Scheme) ctrl.Options {
	onPool := labels.SelectorFromSet(labels.Set{storagev1alpha1.LabelVolumePool: o.Pool})
	return manageroptions.WaitForServer(ctx, ctrl.Options{
		Scheme:  scheme,
		Metrics: metricsserver.Options{BindAddress: o.MetricsBindAddress},
		// Several volumeproviders may run in one process: tests, and providers
		// that serve more than one pool.
		Controller:                    config.Controller{SkipNameValidation: ptr.To(true)},
		LeaderElection:                !o.DisableLeaderElection,
		LeaderElectionID:              o.electionID(),
		LeaderElectionNamespace:       o.LeaderElectionNamespace,
		LeaderElectionReleaseOnCancel: true,
		Cache: cache.Options{NewInformer: informer.Of("central"), ByObject: map[client.Object]cache.ByObject{
			&storagev1alpha1.Volume{}:           {Label: onPool},
			&runtimev1alpha1.VolumeAttachment{}: {Label: onPool},
			// The pool's reports, which central labels with it (design §4.26).
			&runtimev1alpha1.HostProviderStatus{}: {Label: onPool},
			// Read only with Cells.
			&computev1alpha1.ComputeCell{}: providercell.ByObject(),
		}},
	})
}
