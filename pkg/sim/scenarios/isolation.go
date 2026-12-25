//go:build unix

// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"

	authenticationv1 "k8s.io/api/authentication/v1"
	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	networkingv1alpha1 "github.com/ectobase/ectobase/api/networking/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/sim"
)

var isolation = scenario("isolation",
	"The identity of each host reads what it runs in the cell, the volumes' credentials included, and that of each cell what central gave to it, without a credential; each is refused what others run, and every change beyond its own report. A provider's identity writes nothing of another provider's.",
	func(ctx context.Context, w *world) error {
		c := w.cells[0]
		half, err := w.more(ctx, c, false)
		if err != nil {
			return err
		}
		// One for each host of the first cell, and one in the other.
		big, err := w.class(ctx, "big", half)
		if err != nil {
			return err
		}
		var all []*placed
		for i, where := range []*cell{c, c, w.cells[1]} {
			name := fmt.Sprintf("vm-%d", i)
			if err := w.volume(ctx, name); err != nil {
				return err
			}
			m := w.machine(name, []*cell{where}, ofClass(big), withVolume(name))
			if err := w.create(ctx, m); err != nil {
				return err
			}
			if err := w.holds(ctx, m, name, 1); err != nil {
				return err
			}
			at, h, err := w.cellOf(ctx, m)
			if err != nil {
				return err
			}
			all = append(all, &placed{cell: at, host: h, assignment: copyName(name, 1), execution: w.run(m, 1)})
		}
		if all[0].host.Name() == all[1].host.Name() {
			return w.unexpected("no two Machines are on a host that has room for one", errors.New("two are on "+all[0].host.Name()), 0, w.in(c, "get hostallocations -o yaml"))
		}

		for _, pair := range [][2]*placed{{all[0], all[1]}, {all[1], all[0]}} {
			if err := w.hostAlone(ctx, pair[0], pair[1]); err != nil {
				return err
			}
		}
		for _, pair := range [][2]*placed{{all[0], all[2]}, {all[2], all[0]}} {
			if err := w.unknownIn(ctx, pair[0], pair[1].cell); err != nil {
				return err
			}
			if err := w.cellAlone(ctx, pair[0], pair[1]); err != nil {
				return err
			}
		}
		return w.providersAlone(ctx, all[0].assignment, "vm-0")
	}, TwoCells, TwoHosts)

// placed is a Machine's two instances, and where it runs. The assignment is in central, with
// its cell's identity to read it. The execution is in the cell, with its host's.
type placed struct {
	cell                  *cell
	host                  *sim.Host
	assignment, execution string
}

// request is one that an API server has to refuse, with one of reasons.
type request struct {
	what    string
	err     error
	reasons []metav1.StatusReason
}

const (
	forbidden    = metav1.StatusReasonForbidden
	notFound     = metav1.StatusReasonNotFound
	invalid      = metav1.StatusReasonInvalid
	unauthorized = metav1.StatusReasonUnauthorized
)

// refusedAll fails for the first request that was served, or refused for another
// reason than it should be.
func (w *world) refusedAll(who string, requests ...request) error {
	for _, r := range requests {
		if r.err != nil && slices.Contains(r.reasons, apierrors.ReasonForError(r.err)) {
			continue
		}
		seen := r.err
		if seen == nil {
			seen = errors.New("it was served")
		}
		return w.unexpected(fmt.Sprintf("%s is refused %s (%v)", who, r.what, r.reasons), seen, 0)
	}
	return nil
}

// grantsOf are empty grants with the names of those of instance.
func (w *world) grantsOf(instance string) []client.Object {
	meta := func(name string) metav1.ObjectMeta {
		return metav1.ObjectMeta{Namespace: w.ns, Name: instance + "." + name}
	}
	return []client.Object{&runtimev1alpha1.VolumeAttachment{ObjectMeta: meta(volumeName)}, &runtimev1alpha1.NetworkAttachment{ObjectMeta: meta(interfaceName)}}
}

func (w *world) instance(name string) *runtimev1alpha1.MachineInstance {
	return &runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: name}}
}

func patch(body string, args ...any) client.Patch {
	return client.RawPatch(mergePatch, fmt.Appendf(nil, body, args...))
}

func get(ctx context.Context, api client.Client, o client.Object) error {
	return api.Get(ctx, client.ObjectKeyFromObject(o), o)
}

// breach is what a request that has to be refused would write.
const breach = `{"metadata":{"annotations":{"breach":"1"}}}`

// readsOwn checks what who reads through api of the instance one: the instance and its
// grants. own are all that label selects. credential: the volume's is in its grant, and else
// the grant has none.
func (w *world) readsOwn(ctx context.Context, who string, api client.Client, label client.MatchingLabels, own []string, one string, credential bool) error {
	for _, o := range append(w.grantsOf(one), w.instance(one)) {
		if err := get(ctx, api, o); err != nil {
			return w.unexpected(fmt.Sprintf("%s reads its own %s %s", who, kindOf(o), o.GetName()), err, 0)
		}
		v, ok := o.(*runtimev1alpha1.VolumeAttachment)
		if !ok {
			continue
		}
		if !credential {
			if v.Status.Authorization != nil {
				return w.unexpected("central has no authorization for a volume that a cell gives to its hosts", errors.New("there is one in "+line(v)), 0)
			}
			continue
		}
		if v.Status.Authorization == nil {
			return w.unexpected(fmt.Sprintf("%s reads the authorization of its own %s", who, line(v)), errors.New("there is none"), 0)
		}
		secret := v.Status.Authorization.Credential
		if len(secret) == 0 && w.fixture.Volume == nil {
			return w.unexpected(fmt.Sprintf("%s reads the credential of its own %s", who, line(v)), errors.New("it is empty"), 0)
		}
		if len(secret) > 0 && bytes.Contains(v.Status.Context, secret) {
			return w.unexpected("the volume's credential is in the authorization of its grant only", errors.New("the context of "+v.Name+" has it too"), 0)
		}
	}
	list := &runtimev1alpha1.MachineInstanceList{}
	if err := api.List(ctx, list, client.InNamespace(w.ns), label); err != nil {
		return w.unexpected(who+" lists its own instances", err, 0)
	}
	var names []string
	for _, i := range list.Items {
		names = append(names, i.Name)
	}
	slices.Sort(names)
	if !slices.Equal(names, own) {
		return w.unexpected(fmt.Sprintf("%s lists its own instances %v and no other", who, own), fmt.Errorf("it got %v", names), 0)
	}
	return nil
}

// hostAlone checks what the identity of own's host may do in its cell. other runs on
// another host of it.
func (w *world) hostAlone(ctx context.Context, own, other *placed) error {
	cfg, err := own.host.Config()
	if err != nil {
		return err
	}
	api, err := client.New(cfg, client.Options{Scheme: w.central.Scheme()})
	if err != nil {
		return err
	}
	who := "the host " + own.host.Name()
	of := func(h *sim.Host) []client.Object {
		return []client.Object{
			&runtimev1alpha1.Host{ObjectMeta: metav1.ObjectMeta{Name: h.Name()}},
			&runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: h.Name()}},
			&coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.DefaultHostLeaseNamespace, Name: h.Name()}},
		}
	}
	for _, o := range of(own.host) {
		if err := get(ctx, api, o); err != nil {
			return w.unexpected(fmt.Sprintf("%s reads its own %s", who, kindOf(o)), err, 0)
		}
	}
	label := client.MatchingLabels{runtimev1alpha1.LabelHost: own.host.Name()}
	if err := w.readsOwn(ctx, who, api, label, []string{own.execution}, own.execution, true); err != nil {
		return err
	}

	in, theirs := client.InNamespace(w.ns), client.MatchingLabels{runtimev1alpha1.LabelHost: other.host.Name()}
	requests := []request{
		{"every Host", api.List(ctx, &runtimev1alpha1.HostList{}), []metav1.StatusReason{forbidden}},
		{"every instance", api.List(ctx, &runtimev1alpha1.MachineInstanceList{}, in), []metav1.StatusReason{forbidden}},
		{"the instances of " + other.host.Name(), api.List(ctx, &runtimev1alpha1.MachineInstanceList{}, in, theirs), []metav1.StatusReason{forbidden}},
		{"the VolumeAttachments of " + other.host.Name(), api.List(ctx, &runtimev1alpha1.VolumeAttachmentList{}, in, theirs), []metav1.StatusReason{forbidden}},
		{"the Fences", api.List(ctx, &runtimev1alpha1.FenceList{}, in), []metav1.StatusReason{forbidden}},
		{"another instance's status, to write", api.Status().Patch(ctx, w.instance(other.execution), patch(`{"status":{"message":"breach"}}`)), []metav1.StatusReason{notFound}},
		{"to move its own instance to " + other.host.Name(), api.Patch(ctx, w.instance(own.execution), patch(`{"spec":{"hostRef":{"name":%q}}}`, other.host.Name())), []metav1.StatusReason{forbidden, invalid}},
		{"to delete its own instance", api.Delete(ctx, w.instance(own.execution)), []metav1.StatusReason{forbidden}},
		{"a new instance", api.Create(ctx, w.instance("breach")), []metav1.StatusReason{forbidden}},
	}
	for _, o := range of(other.host) {
		what := kindOf(o) + " of " + other.host.Name()
		requests = append(requests, request{"the " + what, get(ctx, api, o), []metav1.StatusReason{forbidden}},
			request{"the " + what + ", to write", api.Patch(ctx, o, patch(breach)), []metav1.StatusReason{forbidden}})
	}
	for _, o := range append(w.grantsOf(other.execution), w.instance(other.execution)) {
		what := kindOf(o) + " " + o.GetName()
		requests = append(requests, request{"the " + what, get(ctx, api, o), []metav1.StatusReason{notFound}},
			request{"the " + what + ", to write", api.Patch(ctx, o, patch(breach)), []metav1.StatusReason{notFound}})
	}
	return w.refusedAll(who, requests...)
}

// unknownIn: other's API server knows neither the certificate of own's host nor that
// of own's administrator.
func (w *world) unknownIn(ctx context.Context, own *placed, other *cell) error {
	host, err := own.host.Config()
	if err != nil {
		return err
	}
	for who, from := range map[string]*rest.Config{"the host " + own.host.Name(): host, "the administrator of " + own.cell.Name(): own.cell.Config()} {
		cfg := rest.CopyConfig(other.Config())
		cfg.CertData, cfg.KeyData = from.CertData, from.KeyData
		api, err := client.New(cfg, client.Options{Scheme: w.central.Scheme(), Mapper: other.api.RESTMapper()})
		if err != nil {
			return err
		}
		if err := w.refusedAll(who, request{"the API of " + other.Name(), api.List(ctx, &runtimev1alpha1.HostList{}), []metav1.StatusReason{unauthorized}}); err != nil {
			return err
		}
	}
	return nil
}

// cellAlone checks what the identity of own's cell may do in central. other runs in
// another cell.
func (w *world) cellAlone(ctx context.Context, own, other *placed) error {
	cfg, err := own.cell.Principal()
	if err != nil {
		return err
	}
	api, err := client.New(cfg, client.Options{Scheme: w.central.Scheme(), Mapper: w.central.RESTMapper()})
	if err != nil {
		return err
	}
	who := "the cell " + own.cell.Name()
	of := func(c *cell) []client.Object {
		return []client.Object{
			&computev1alpha1.ComputeCell{ObjectMeta: metav1.ObjectMeta{Name: c.Name()}},
			&coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: computev1alpha1.CellNamespace, Name: computev1alpha1.CellLeaseName(c.Name())}},
		}
	}
	for _, o := range of(own.cell) {
		if err := get(ctx, api, o); err != nil {
			return w.unexpected(fmt.Sprintf("%s reads its own %s", who, kindOf(o)), err, 0)
		}
	}
	placedOn := &runtimev1alpha1.MachineInstanceList{}
	label := client.MatchingLabels{runtimev1alpha1.LabelCell: own.cell.Name()}
	if err := w.central.List(ctx, placedOn, client.InNamespace(w.ns), label); err != nil {
		return err
	}
	var names []string
	for _, i := range placedOn.Items {
		names = append(names, i.Name)
	}
	slices.Sort(names)
	if err := w.readsOwn(ctx, who, api, label, names, own.assignment, false); err != nil {
		return err
	}

	to := &computev1alpha1.ComputeCell{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: other.cell.Name()}, to); err != nil {
		return err
	}
	move := patch(`{"spec":{"cellRef":{"name":%q,"uid":%q}}}`, to.Name, to.UID)
	in, theirs := client.InNamespace(w.ns), client.MatchingLabels{runtimev1alpha1.LabelCell: to.Name}
	requests := []request{
		{"every ComputeCell", api.List(ctx, &computev1alpha1.ComputeCellList{}), []metav1.StatusReason{forbidden}},
		{"the Machines", api.List(ctx, &computev1alpha1.MachineList{}, in), []metav1.StatusReason{forbidden}},
		{"the Volumes", api.List(ctx, &storagev1alpha1.VolumeList{}, in), []metav1.StatusReason{forbidden}},
		{"the Fences", api.List(ctx, &runtimev1alpha1.FenceList{}, in), []metav1.StatusReason{forbidden}},
		{"the Secrets", api.List(ctx, &corev1.SecretList{}), []metav1.StatusReason{forbidden}},
		{"every instance", api.List(ctx, &runtimev1alpha1.MachineInstanceList{}, in), []metav1.StatusReason{forbidden}},
		{"the instances of " + to.Name, api.List(ctx, &runtimev1alpha1.MachineInstanceList{}, in, theirs), []metav1.StatusReason{forbidden}},
		{"the VolumeAttachments of " + to.Name, api.List(ctx, &runtimev1alpha1.VolumeAttachmentList{}, in, theirs), []metav1.StatusReason{forbidden}},
		{"the instance " + other.assignment, get(ctx, api, w.instance(other.assignment)), []metav1.StatusReason{notFound}},
		// The authorizer or the boundary, whichever sees it first.
		{"to delete the instance " + other.assignment, api.Delete(ctx, w.instance(other.assignment)), []metav1.StatusReason{forbidden, notFound}},
		{"to delete its own instance", api.Delete(ctx, w.instance(own.assignment)), []metav1.StatusReason{forbidden}},
		{"a new instance", api.Create(ctx, w.instance("breach")), []metav1.StatusReason{forbidden}},
		{"to move its own instance to " + to.Name, api.Patch(ctx, w.instance(own.assignment), move), []metav1.StatusReason{forbidden}},
	}
	for _, o := range of(other.cell) {
		what := kindOf(o) + " of " + to.Name
		requests = append(requests, request{"the " + what, get(ctx, api, o), []metav1.StatusReason{forbidden}},
			request{"the " + what + ", to write", api.Patch(ctx, o, patch(breach)), []metav1.StatusReason{forbidden}})
	}
	for _, o := range w.grantsOf(own.assignment) {
		requests = append(requests, request{"to move its own " + kindOf(o) + " " + o.GetName() + " to " + to.Name, api.Patch(ctx, o, move), []metav1.StatusReason{forbidden, invalid}})
	}
	for _, o := range w.grantsOf(other.assignment) {
		what := kindOf(o) + " " + o.GetName()
		requests = append(requests, request{"the " + what, get(ctx, api, o), []metav1.StatusReason{notFound}},
			request{"the " + what + ", to write", api.Patch(ctx, o, patch(`{"metadata":{"finalizers":["breach.ectobase.dev/x"]}}`)), []metav1.StatusReason{notFound}},
			request{"the " + what + ", to bind", api.Status().Patch(ctx, o, patch(`{"status":{"hostBinding":{"revision":99,"hostRef":{"name":"breach","uid":"breach"},"instanceUID":"breach","machineEpoch":1}}}`)), []metav1.StatusReason{notFound, forbidden}})
	}
	return w.refusedAll(who, requests...)
}

// providersAlone checks that the two identities that serve instance's grants, one a
// volume's and one a network's, write nothing of each other's. volume is instance's.
func (w *world) providersAlone(ctx context.Context, instance, volume string) error {
	grants := w.grantsOf(instance)
	va, na := grants[0].(*runtimev1alpha1.VolumeAttachment), grants[1].(*runtimev1alpha1.NetworkAttachment)
	for _, o := range grants {
		if err := get(ctx, w.central, o); err != nil {
			return err
		}
	}
	if va.Spec.StorageProviderRef == nil {
		return fmt.Errorf("the %s %s names no VolumePool (spec.storageProviderRef)", kindOf(va), va.Name)
	}
	if na.Spec.PluginRef == nil {
		return fmt.Errorf("the %s %s names no NetworkPlugin (spec.pluginRef)", kindOf(na), na.Name)
	}
	pool, plugin := &storagev1alpha1.VolumePool{}, &networkingv1alpha1.NetworkPlugin{}
	if err := w.central.Get(ctx, client.ObjectKey{Name: va.Spec.StorageProviderRef.Name}, pool); err != nil {
		return err
	}
	if err := w.central.Get(ctx, client.ObjectKey{Name: na.Spec.PluginRef.Name}, plugin); err != nil {
		return err
	}
	if pool.Spec.IdentityRef == nil {
		return fmt.Errorf("the VolumePool %s registers no provider identity (spec.identityRef)", pool.Name)
	}
	vol := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Namespace: w.ns, Name: volume}}
	for _, x := range []struct {
		who, identity string
		theirs        []client.Object
	}{
		{"the provider of VolumePool " + pool.Name, pool.Spec.IdentityRef.Name, []client.Object{na}},
		{"the provider of NetworkPlugin " + plugin.Name, plugin.Spec.IdentityRef.Name, []client.Object{va, vol}},
	} {
		sa, token := &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Namespace: runtimev1alpha1.ProviderNamespace, Name: x.identity}}, &authenticationv1.TokenRequest{}
		if err := w.central.SubResource("token").Create(ctx, sa, token); err != nil {
			return fmt.Errorf("a token of %s: %w", x.who, err)
		}
		cfg := rest.AnonymousClientConfig(w.env.Central().Config())
		cfg.BearerToken = token.Status.Token
		api, err := client.New(cfg, client.Options{Scheme: w.central.Scheme(), Mapper: w.central.RESTMapper()})
		if err != nil {
			return err
		}
		var requests []request
		for _, o := range x.theirs {
			what := "the " + kindOf(o) + " " + o.GetName()
			write := func(status bool, body client.Patch) error {
				if c := o.DeepCopyObject().(client.Object); status {
					return api.Status().Patch(ctx, c, body)
				} else {
					return api.Patch(ctx, c, body)
				}
			}
			requests = append(requests,
				request{what + ", its phase", write(true, patch(`{"status":{"phase":"Pending"}}`)), []metav1.StatusReason{forbidden}},
				request{what + ", its finalizers", write(false, patch(`{"metadata":{"finalizers":null}}`)), []metav1.StatusReason{forbidden}},
				request{what + ", to write", write(false, patch(breach)), []metav1.StatusReason{forbidden}},
				request{what + ", to delete", api.Delete(ctx, o.DeepCopyObject().(client.Object)), []metav1.StatusReason{forbidden}})
		}
		if err := w.refusedAll(x.who, requests...); err != nil {
			return err
		}
	}
	return nil
}
