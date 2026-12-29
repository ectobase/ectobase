// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"go.opendefense.cloud/kit/envtest"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/internal/fence"
	"github.com/ectobase/ectobase/internal/testenv"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

var seq atomic.Int64

// uniq is base made unique in the suite: every spec has cells and
// objects of its own, so one spec's revocations touch no other's.
func uniq(base string) string { return fmt.Sprintf("%s-%d", base, seq.Add(1)) }

// uniqRange returns the host range of one more cell, and its first address.
func uniqRange() (hostRange, address string) {
	n := seq.Add(1)
	return fmt.Sprintf("10.%d.%d.0/24", 80+n>>8, n&0xff), fmt.Sprintf("10.%d.%d.1", 80+n>>8, n&0xff)
}

// cellFixture is a registered cell and its identity in central.
type cellFixture struct {
	Name    string
	CellUID types.UID
	User    string        // the user name of its certificate
	Cfg     *rest.Config  // the cell, through kube-apiserver
	C       client.Client // the cell's client, through kube-apiserver
}

// Ref is the cell by name and UID, as an assignment names it.
func (f *cellFixture) Ref() *runtimev1alpha1.CellObjectReference {
	return &runtimev1alpha1.CellObjectReference{Name: f.Name, UID: f.CellUID}
}

// On is the cell on replica r, reached directly with its user and groups (as
// kube-apiserver's aggregator forwards them).
func (f *cellFixture) On(r *envtest.Server) *rest.Config {
	return r.Config(f.User, "", testenv.PrincipalGroups...)
}

// newCell creates a registered cell.
func newCell(ctx context.Context, base string) *cellFixture {
	f := &cellFixture{Name: uniq("cell-" + base)}
	hostRange, _ := uniqRange()
	cell := &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: f.Name},
		Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive, HostRanges: []string{hostRange}}}
	Expect(central.Create(ctx, cell)).To(Succeed())
	f.CellUID = cell.UID
	DeferCleanup(func(ctx context.Context) {
		_ = central.Delete(ctx, &computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: f.Name}})
	})
	f.User = computev1alpha1.CellUserName(cell)
	f.Cfg = testenv.AsCell(f.User)
	register(ctx, f.Name, "id-"+f.Name)
	var err error
	f.C, err = client.New(f.Cfg, client.Options{Scheme: central.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	return f
}

// register writes cell's registration as an operator.
func register(ctx context.Context, cell, identity string) uint64 {
	var rv uint64
	updateCell(ctx, cell, func(c *computev1alpha1.ComputeCell) {
		c.Status.Registration = &computev1alpha1.CellRegistration{CellIdentityUID: types.UID(identity), RegisteredAt: metav1.Now()}
	}, true, &rv)
	return rv
}

// updateCell changes cell as an operator (status: its status), returning
// the revision of the write in rv.
func updateCell(ctx context.Context, cell string, mut func(*computev1alpha1.ComputeCell), status bool, rv *uint64) {
	Eventually(func() error {
		c := &computev1alpha1.ComputeCell{}
		if err := central.Get(ctx, client.ObjectKey{Name: cell}, c); err != nil {
			return err
		}
		mut(c)
		var err error
		if status {
			err = central.Status().Update(ctx, c)
		} else {
			err = central.Update(ctx, c)
		}
		if err == nil && rv != nil {
			*rv = fence.ResourceVersion(c)
		}
		return err
	}).Should(Succeed())
}

// revoke sets cell's spec.revoked and returns the revision of the change.
func revoke(ctx context.Context, cell string) uint64 {
	var rv uint64
	updateCell(ctx, cell, func(c *computev1alpha1.ComputeCell) { c.Spec.Revoked = true }, false, &rv)
	return rv
}

// renumber takes every certificate from cell that it has: an operator raises
// its number.
func renumber(ctx context.Context, cell string) uint64 {
	var rv uint64
	updateCell(ctx, cell, func(c *computev1alpha1.ComputeCell) { c.Spec.CredentialGeneration++ }, false, &rv)
	return rv
}

// cordon moves cell to Cordoned: a change of an authorization input that
// leaves the principal its scope.
func cordon(ctx context.Context, cell string) uint64 {
	var rv uint64
	updateCell(ctx, cell, func(c *computev1alpha1.ComputeCell) { c.Spec.Lifecycle = computev1alpha1.CellCordoned }, false, &rv)
	return rv
}

// placed creates an assignment committed to cell (cellRef, by name and UID, and label): the
// first of machine name, or the one of a name with its epoch.
func placed(ctx context.Context, cell *cellFixture, name string) *runtimev1alpha1.MachineInstance {
	return placedOn(ctx, cell.Ref(), name)
}

// placedOn is placed on ref; nil commits it to no cell yet.
func placedOn(ctx context.Context, ref *runtimev1alpha1.CellObjectReference, name string) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	inst := assignment(ref, name)
	Expect(central.Create(ctx, inst)).To(Succeed())
	return inst
}

// assignment is what placedOn creates.
func assignment(ref *runtimev1alpha1.CellObjectReference, name string) *runtimev1alpha1.MachineInstance {
	GinkgoHelper()
	machine, number, ok := strings.Cut(name, ".e")
	if !ok {
		number = "1"
	}
	epoch, err := strconv.ParseInt(number, 10, 64)
	Expect(err).NotTo(HaveOccurred(), name)
	inst := &runtimev1alpha1.MachineInstance{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: machine + ".e" + number},
		Spec: runtimev1alpha1.MachineInstanceSpec{MachineRef: runtimev1alpha1.MachineReference{Name: machine, UID: types.UID("m-" + machine)}, Epoch: epoch,
			Role: runtimev1alpha1.RoleAssignment, Delegation: testenv.DelegatedRange(epoch), Class: runtimev1alpha1.InstanceClass{Name: "small"},
			CellRef: ref},
	}
	if ref != nil {
		inst.Labels = map[string]string{runtimev1alpha1.LabelCell: ref.Name}
	}
	return inst
}

// put records what inst delegates, as central does before it creates a grant: the change to
// its record, which its finalizer holds.
func put(ctx context.Context, inst *runtimev1alpha1.MachineInstance, change func(*runtimev1alpha1.DelegatedSubjects)) {
	GinkgoHelper()
	Expect(central.Get(ctx, client.ObjectKeyFromObject(inst), inst)).To(Succeed())
	if controllerutil.AddFinalizer(inst, runtimev1alpha1.FinalizerDelegation) {
		Expect(central.Update(ctx, inst)).To(Succeed())
	}
	if inst.Status.Delegation == nil {
		inst.Status.Delegation = &runtimev1alpha1.InstanceDelegationStatus{Phase: runtimev1alpha1.DelegationPhasePreparing, Subjects: &runtimev1alpha1.DelegatedSubjects{}}
	}
	change(inst.Status.Delegation.Subjects)
	Expect(central.Status().Update(ctx, inst)).To(Succeed())
}

// volumeGrant creates a VolumeAttachment of inst on inst's cell, of a volume on its record.
func volumeGrant(ctx context.Context, inst *runtimev1alpha1.MachineInstance, name string) *runtimev1alpha1.VolumeAttachment {
	GinkgoHelper()
	put(ctx, inst, func(s *runtimev1alpha1.DelegatedSubjects) {
		s.Volumes = append(s.Volumes, runtimev1alpha1.FenceVolume{VolumeUID: types.UID("v-" + name), Pool: "ssd", UpToEpoch: inst.Spec.Delegation.UpToEpoch})
	})
	g := &runtimev1alpha1.VolumeAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{
			storagev1alpha1.LabelVolumeUID: "v-" + name, storagev1alpha1.LabelVolumePool: "ssd"}},
		Spec: runtimev1alpha1.VolumeAttachmentSpec{VolumeRef: runtimev1alpha1.LocalObjectReference{Name: "vol-" + name},
			InstanceName: inst.Name, InstanceUID: inst.UID, Volume: "vol-" + name, Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive,
			CellRef: inst.Spec.CellRef, Delegation: inst.Spec.Delegation},
	}
	if ref := inst.Spec.CellRef; ref != nil {
		g.Labels[runtimev1alpha1.LabelCell] = ref.Name
	}
	Expect(central.Create(ctx, g)).To(Succeed())
	return g
}

// networkGrant is volumeGrant for the interface eth0.
func networkGrant(ctx context.Context, inst *runtimev1alpha1.MachineInstance, name string) *runtimev1alpha1.NetworkAttachment {
	GinkgoHelper()
	put(ctx, inst, func(s *runtimev1alpha1.DelegatedSubjects) {
		s.Plugins = append(s.Plugins, runtimev1alpha1.FenceNetworkPlugin{Plugin: "evpn", Interfaces: []runtimev1alpha1.FenceInterface{{Name: "eth0", UpToEpoch: inst.Spec.Delegation.UpToEpoch}}})
	})
	g := &runtimev1alpha1.NetworkAttachment{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: map[string]string{
			runtimev1alpha1.LabelCell: inst.Spec.CellRef.Name, runtimev1alpha1.LabelProvider: "evpn"}},
		Spec: runtimev1alpha1.NetworkAttachmentSpec{ClassName: "evpn", InstanceName: inst.Name, InstanceUID: inst.UID,
			Interface: "eth0", Epoch: inst.Spec.Epoch, Mode: runtimev1alpha1.GrantModeActive, CellRef: inst.Spec.CellRef, Delegation: inst.Spec.Delegation},
	}
	Expect(central.Create(ctx, g)).To(Succeed())
	return g
}

// touch changes an annotation of obj as an operator, a write at a later
// revision, and returns that revision.
func touch(ctx context.Context, obj client.Object) uint64 {
	Eventually(func() error {
		if err := central.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
			return err
		}
		a := obj.GetAnnotations()
		if a == nil {
			a = map[string]string{}
		}
		a["test.ectobase.dev/touched"] = time.Now().Format(time.RFC3339Nano)
		obj.SetAnnotations(a)
		return central.Update(ctx, obj)
	}).Should(Succeed())
	return fence.ResourceVersion(obj)
}

// clientFor is a client of cfg.
func clientFor(cfg *rest.Config) client.Client {
	c, err := client.New(cfg, client.Options{Scheme: central.Scheme()})
	Expect(err).NotTo(HaveOccurred())
	return c
}

// cellSelector selects cell's objects.
func cellSelector(cell string) string { return runtimev1alpha1.LabelCell + "=" + cell }

// grantsOf lists cell's VolumeAttachments with cfg; it returns the list's
// resourceVersion.
func grantsOf(ctx context.Context, cfg *rest.Config, cell string) (*runtimev1alpha1.VolumeAttachmentList, error) {
	return versioned.NewForConfigOrDie(cfg).RuntimeV1alpha1().VolumeAttachments(ns).List(ctx, metav1.ListOptions{LabelSelector: cellSelector(cell)})
}

// watchGrants watches cell's VolumeAttachments with cfg from rv ("": from
// current state), with bookmarks.
func watchGrants(ctx context.Context, cfg *rest.Config, cell, rv string) (watch.Interface, error) {
	return versioned.NewForConfigOrDie(cfg).RuntimeV1alpha1().VolumeAttachments(ns).Watch(ctx,
		metav1.ListOptions{LabelSelector: cellSelector(cell), ResourceVersion: rv, AllowWatchBookmarks: true})
}

// recorder collects a watch's events until it closes.
type recorder struct {
	mu     sync.Mutex
	events []watch.Event
	closed bool
}

func record(w watch.Interface) *recorder {
	r := &recorder{}
	go func() {
		for ev := range w.ResultChan() {
			r.mu.Lock()
			r.events = append(r.events, ev)
			r.mu.Unlock()
		}
		r.mu.Lock()
		r.closed = true
		r.mu.Unlock()
	}()
	DeferCleanup(w.Stop)
	return r
}

// Closed reports whether the watch closed.
func (r *recorder) Closed() bool { r.mu.Lock(); defer r.mu.Unlock(); return r.closed }

// AtOrPast returns the events (bookmarks included) at revision rv or later,
// and every error event.
func (r *recorder) AtOrPast(rv uint64) []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []string
	for _, ev := range r.events {
		if ev.Type == watch.Error || fence.ResourceVersion(ev.Object) >= rv {
			out = append(out, fmt.Sprintf("%s@%d", ev.Type, fence.ResourceVersion(ev.Object)))
		}
	}
	return out
}

// Last is the revision of the last event delivered (0: none).
func (r *recorder) Last() uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	var last uint64
	for _, ev := range r.events {
		if ev.Type != watch.Error {
			last = max(last, fence.ResourceVersion(ev.Object))
		}
	}
	return last
}

// isRetryable503 reports a retryable 503 (Retry-After set).
func isRetryable503(err error) bool {
	s, ok := err.(apierrors.APIStatus)
	return ok && apierrors.IsServiceUnavailable(err) && s.Status().Details != nil && s.Status().Details.RetryAfterSeconds > 0
}

// etcd is a client of the etcd central's replicas share.
func etcd() *clientv3.Client {
	c, err := clientv3.New(clientv3.Config{Endpoints: []string{testenv.CentralEtcdURL()}, DialTimeout: 5 * time.Second})
	Expect(err).NotTo(HaveOccurred())
	DeferCleanup(c.Close)
	return c
}

// restore rewrites the stored object whose etcd key ends in suffix, as a
// restore of etcd would, bypassing validation and admission: mut changes
// its JSON. It returns the revision of the write.
func restore(ctx context.Context, suffix string, mut func(map[string]any)) uint64 {
	e := etcd()
	resp, err := e.Get(ctx, "/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	Expect(err).NotTo(HaveOccurred())
	var key string
	for _, kv := range resp.Kvs {
		if strings.HasSuffix(string(kv.Key), suffix) {
			key = string(kv.Key)
		}
	}
	Expect(key).NotTo(BeEmpty(), "no etcd key ends in %s", suffix)
	got, err := e.Get(ctx, key)
	Expect(err).NotTo(HaveOccurred())
	Expect(got.Kvs).To(HaveLen(1))
	var obj map[string]any
	Expect(json.Unmarshal(got.Kvs[0].Value, &obj)).To(Succeed(), "central stores JSON: %q", got.Kvs[0].Value[:min(16, len(got.Kvs[0].Value))])
	mut(obj)
	raw, err := json.Marshal(obj)
	Expect(err).NotTo(HaveOccurred())
	put, err := e.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", got.Kvs[0].ModRevision)).Then(clientv3.OpPut(key, string(raw))).Commit()
	Expect(err).NotTo(HaveOccurred())
	Expect(put.Succeeded).To(BeTrue())
	return uint64(put.Header.Revision)
}

// rawGet is a GET of path with cfg that is never retried (client-go
// retries a 503 with Retry-After): its status and Retry-After. The body
// is not read: a watch that opens is closed at once.
func rawGet(ctx context.Context, cfg *rest.Config, path string) (int, string) {
	c, err := rest.HTTPClientFor(cfg)
	Expect(err).NotTo(HaveOccurred())
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimSuffix(cfg.Host, "/")+path, nil)
	Expect(err).NotTo(HaveOccurred())
	resp, err := c.Do(req)
	Expect(err).NotTo(HaveOccurred())
	_ = resp.Body.Close()
	return resp.StatusCode, resp.Header.Get("Retry-After")
}

// grantPath is the path of cell's VolumeAttachments (name: one of them),
// watch: a watch of them.
func grantPath(cell, name string, watch bool) string {
	p := "/apis/runtime.ectobase.dev/v1alpha1/namespaces/" + ns + "/volumeattachments"
	if name != "" {
		return p + "/" + name
	}
	p += "?labelSelector=" + url.QueryEscape(cellSelector(cell))
	if watch {
		p += "&watch=1"
	}
	return p
}

// liveRef is the cell name as central has it now, by name and UID.
func liveRef(ctx context.Context, name string) *runtimev1alpha1.CellObjectReference {
	c := &computev1alpha1.ComputeCell{}
	Expect(central.Get(ctx, client.ObjectKey{Name: name}, c)).To(Succeed())
	return &runtimev1alpha1.CellObjectReference{Name: c.Name, UID: c.UID}
}
