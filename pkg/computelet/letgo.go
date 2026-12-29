// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/statement"
	"github.com/ectobase/ectobase/internal/applyutil"
)

// How this host lets go of a volume (M5 contracts, section 13). Every Unstage
// is final: the host never stages the grant again. A backend that needs the
// host's word gets it as the statement the VolumePlugin signs, which the
// computelet puts on the grant, unread. The statement names a binding, so the host has to know its revision, and it says
// so also of a volume it never staged: only then does the backend know that a
// credential it gave out is used by nobody.

// errBindingPending: the grant was read without its binding to this host, and changed
// since: it stays held.
var errBindingPending = errors.New("the grant was read without its binding to this host")

// boundHere is the revision of va's binding to host, of whatever generation, as
// the copy shows it, or 0.
func boundHere(va *runtimev1alpha1.VolumeAttachment, host *corev1alpha1.HostIncarnation) int64 {
	here := runtimev1alpha1.HostReference{Name: host.GetName(), UID: types.UID(host.GetUid())}
	if b := va.Status.HostBinding; b != nil && b.HostRef.SameHost(here) {
		return b.Revision
	}
	if a := va.Status.Authorization; a != nil && a.HostRef.SameHost(here) {
		return a.BindingRevision
	}
	return 0
}

// letGo unstages the volume grant copy va, once the machine no longer uses its
// disk, for good, and returns what the plugin says of it: a statement, unset if
// its backend needs none. It is sent to the plugin that staged va
// (Journal.StagedBy) and to no other, whatever driver another claims; for a
// volume never staged here, to the plugin that would have.
//
// While that plugin is out, or is not known because the journal is not usable,
// it is errPluginGone, and va stays held; also if it staged va in this boot and does
// not know it any more (see sessionConn.forgot). A copy whose ids are missing was never
// staged under them. Holding it would hold it forever.
//
// Without a binding to host nothing was ever authorized here, and there is
// nothing to say. Whoever writes first, the cell the binding or this host its
// letting go, has the other refused (see releaseVolume).
func (r *instanceReconciler) letGo(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, host *corev1alpha1.HostIncarnation) (*corev1alpha1.SignedStatement, error) {
	req, err := UnstageRequest(va, host)
	if errors.Is(err, ErrInvalid) {
		ctrl.LoggerFrom(ctx).Info("unstaging nothing: the volume grant copy has no ids", "volume", va.Spec.Volume, "reason", err.Error())
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	plugins, err := r.unstagePlugins(va, req)
	if err != nil {
		return nil, fmt.Errorf("%w: volume %s is only ever unstaged through the volume plugin that staged it, or would have (%w): restore the plugin's socket on host %s, or remove the finalizer %s from grant copy %s by hand to forget the attachment",
			errPluginGone, va.Spec.Volume, err, r.host, runtimev1alpha1.FinalizerComputelet, va.Name)
	}
	var said *corev1alpha1.SignedStatement
	for _, p := range plugins {
		resp, err := eriCall(ctx, r, p.Endpoint, p.client.Unstage, req)
		if errors.Is(err, errPluginForgot) {
			return nil, forgotten("volume "+va.Spec.Volume, r.host, err)
		}
		if ignoreERINotFound(err) != nil {
			return nil, fmt.Errorf("unstaging volume %s: %w", va.Spec.Volume, err)
		}
		if said == nil {
			said = resp.GetStatement()
		}
	}
	if said == nil && len(plugins) > 0 {
		ctrl.LoggerFrom(ctx).Info("the volume plugin let go of the volume without a statement: a backend that needs one goes on waiting", "volume", va.Spec.Volume, "grant", va.Name)
	}
	return said, nil
}

// forgotten is errPluginGone for what, whose plugin says that it has no such
// attachment although it made it.
func forgotten(what, host string, err error) error {
	return fmt.Errorf("%w: %s stays held, as host %s may still have its device: %w. %s", errPluginGone, what, host, err, forgottenWayOut)
}

// forgottenWayOut is what an operator does about an attachment that its plugin forgot.
const forgottenWayOut = "Restart the host, which then lets it go. If the storage still waits for the host's word, or the host cannot be restarted, an operator can order the recovery of the Machine (" + computev1alpha1.AnnotationRecover + ")"

// unstagePlugins are the plugins va's Unstage goes to: the one that staged it,
// now or before an earlier Unstage; else, if it was bound here, its driver's. A
// copy that never had a connection names no driver and was staged by none: all
// are asked, and any that signs may say so.
func (r *instanceReconciler) unstagePlugins(va *runtimev1alpha1.VolumeAttachment, req *volumepluginv1alpha1.UnstageRequest) ([]volumeConn, error) {
	plugin, staged, err := r.journal.StagedBy(req.GetAttachmentId())
	if err != nil {
		return nil, err
	}
	if !staged {
		plugin = r.journal.UnstagedBy(req.GetAttachmentId())
	}
	if plugin != "" {
		p, err := r.eps.VolumePlugin(plugin)
		return []volumeConn{p}, err
	}
	if req.GetBindingRevision() == 0 {
		return nil, nil
	}
	if conn, err := VolumeConnection(va); err == nil {
		p, err := r.eps.VolumePluginFor(conn.GetDriver())
		return []volumeConn{p}, err
	}
	return r.eps.VolumePlugins()
}

// releaseVolume lets go of the volume grant copy va, which nothing on the host
// uses any more, and drops the computelet's finalizer from it, in one write with
// what its plugin said. Said once for a binding, it is not asked again. A
// grant without a binding to this host is let go only as it was read:
// if the binding came meanwhile, it is errBindingPending, and the next pass says
// how the host let go.
func (r *instanceReconciler) releaseVolume(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, host *corev1alpha1.HostIncarnation) error {
	opts, err := r.saying(ctx, va, host)
	if err != nil {
		return err
	}
	if boundHere(va, host) == 0 {
		opts = append(opts, applyutil.IfUnchanged())
	}
	switch err := applyutil.DropFinalizer(ctx, r.Client, r.reader, va, runtimev1alpha1.FinalizerComputelet, opts...); {
	case errors.Is(err, applyutil.ErrChanged):
		return fmt.Errorf("%w: %w", errBindingPending, err)
	case err != nil:
		return fmt.Errorf("releasing the volume grant copy %s: %w", va.Name, err)
	}
	return nil
}

// saying lets go of va and is the change to its annotations that says so; none
// if va says it already, or nothing is to be said.
func (r *instanceReconciler) saying(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, host *corev1alpha1.HostIncarnation) ([]applyutil.DropOption, error) {
	revision := boundHere(va, host)
	if saidAt(va, revision) {
		return nil, nil
	}
	said, err := r.letGo(ctx, va, host)
	if err != nil || said == nil || revision == 0 {
		return nil, err
	}
	text, err := statement.Encode(said)
	if err != nil {
		return nil, fmt.Errorf("the statement of the volume plugin about volume %s: %w", va.Spec.Volume, err)
	}
	opts := []applyutil.DropOption{applyutil.WithAnnotation(runtimev1alpha1.ReleaseStatementKey(revision), text)}
	if a := va.Status.Authorization; a != nil {
		// The backend asks for nothing older than what it authorized.
		var old []string
		for _, rev := range runtimev1alpha1.ReleaseStatements(va.Annotations) {
			if rev < a.BindingRevision {
				old = append(old, runtimev1alpha1.ReleaseStatementKey(rev))
			}
		}
		opts = append(opts, applyutil.WithoutAnnotations(old...))
	}
	return opts, nil
}

// saidAt reports whether va carries the statement about binding revision.
func saidAt(va *runtimev1alpha1.VolumeAttachment, revision int64) bool {
	return revision > 0 && va.Annotations[runtimev1alpha1.ReleaseStatementKey(revision)] != ""
}

// migratedSource reports whether inst shows that its live migration away from
// this host succeeded. A target's report names no target endpoint.
func migratedSource(inst *runtimev1alpha1.MachineInstance) bool {
	m := inst.Status.Migration
	return m != nil && m.TargetEndpoint != "" && m.Phase == runtimev1alpha1.InstanceMigrationSucceeded
}

// letGoMigrated lets go of the volumes of inst, whose live migration away from
// this host succeeded for good: the target's guest stands still until they are.
// The copies stay held, as the machine is still inst's. It does not wait for
// central's commit.
func (r *instanceReconciler) letGoMigrated(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	if !migratedSource(inst) {
		return nil
	}
	return r.letGoVolumes(ctx, inst)
}

// letGoVolumes lets go of the volumes of inst, which its machine uses no more, and
// says so on their grant copies, once each. The copies stay held. Every volume is
// tried, whatever becomes of the others: a target's guest stands still until all are
// let go, and one that takes too long is cut off.
func (r *instanceReconciler) letGoVolumes(ctx context.Context, inst *runtimev1alpha1.MachineInstance) error {
	list := &runtimev1alpha1.VolumeAttachmentList{}
	if err := r.List(ctx, list, client.InNamespace(inst.Namespace)); err != nil {
		return fmt.Errorf("listing volume grant copies: %w", err)
	}
	var host *corev1alpha1.HostIncarnation
	var held []*runtimev1alpha1.VolumeAttachment
	for i := range list.Items {
		va := &list.Items[i]
		if !heldVolume(inst, va) {
			continue
		}
		if host == nil {
			var err error
			if host, err = r.incarnation(ctx, inst.Spec.HostRef.Generation); err != nil {
				return err
			}
		}
		if !saidAt(va, boundHere(va, host)) {
			held = append(held, va)
		}
	}
	return eachDisk(len(held), func(i int) error { return r.letGoVolume(ctx, held[i], host) })
}

// letGoVolume lets go of the volume grant copy va, and says so on it. Other volumes are
// let go at the same time, with the same host, which is only read.
func (r *instanceReconciler) letGoVolume(ctx context.Context, va *runtimev1alpha1.VolumeAttachment, host *corev1alpha1.HostIncarnation) error {
	// What it said is written once: the cache may not show it yet.
	if err := r.reader.Get(ctx, client.ObjectKeyFromObject(va), va); err != nil {
		return client.IgnoreNotFound(err)
	}
	opts, err := r.saying(ctx, va, host)
	if err != nil {
		return fmt.Errorf("letting go of volume %s: %w", va.Spec.Volume, err)
	}
	if len(opts) == 0 {
		return nil
	}
	if err := applyutil.AnnotateHeld(ctx, r.Client, r.reader, va, runtimev1alpha1.FinalizerComputelet, opts...); err != nil {
		return fmt.Errorf("saying that volume %s was let go: %w", va.Spec.Volume, err)
	}
	return nil
}

// disksAtOnce is how many disks of a VM the host lets go of, or takes over, at the
// same time. A provider hands over as many.
const disksAtOnce = 16

// eachDisk calls do for each of n disks, disksAtOnce at the same time, and returns when
// all are done. One that fails or hangs keeps no other from being tried. The error names
// every disk that failed, but only the first in the order of the disks decides what is
// done about it (Classify, errors.Is), as if the later ones had not been asked. A plugin
// that is gone decides only if there is nothing else: it waits for the resync, and any
// other failure is tried again sooner.
func eachDisk(n int, do func(i int) error) error {
	errs := make([]error, n)
	// Not under the caller's context: each call is bounded by it, and a disk that was
	// skipped would look done.
	workqueue.ParallelizeUntil(context.Background(), disksAtOnce, n, func(i int) { errs[i] = do(i) })
	errs = slices.DeleteFunc(errs, func(err error) bool { return err == nil })
	if len(errs) == 0 {
		return nil
	}
	first := max(0, slices.IndexFunc(errs, func(err error) bool { return !errors.Is(err, errPluginGone) }))
	err := errs[first]
	for _, other := range slices.Delete(errs, first, first+1) {
		err = fmt.Errorf("%w; %v", err, other)
	}
	return err
}
