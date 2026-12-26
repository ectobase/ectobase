// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package providerprincipal is central's ProviderWrites admission plugin
// (cell allocation and fencing design §4.26; user decisions 2026-12-20): a
// provider's facts are written only by the provider's registered identity.
//
// A provider's identity is a ServiceAccount of the providers' namespace
// (runtimev1alpha1.ProviderNamespace), registered by an operator on the
// provider's central object by name and UID: a VolumePool's
// spec.identityRef, a NetworkPlugin's spec.identityRef. Every replica of a
// provider shares it. A caller is that identity only when its user name
// and its UID (forwarded by kube-apiserver) both match the registration
// as stored now, read past every cache: a ServiceAccount recreated under
// the name, a replaced registration, a deleted or recreated provider
// object all fail the match. Field managers name writers; they
// authenticate none, so no rule reads them.
//
// The provider-owned facts, each admitted only from its provider's
// identity:
//   - a HostProviderStatus's status, of a VolumePool or NetworkPlugin
//     report: its providerRef must name the provider object by name and
//     UID; a MachineRuntime report's in central is the broker's reflection,
//     left to CellPrincipalWrites;
//   - a VolumePool's status, and a NetworkPlugin's;
//   - a Fence's enforcer entries, each its enforcer's: volumepool/<pool>
//     the pool's provider, any other the network plugin's;
//   - a Volume's FenceIntegrity condition, its pool's provider's.
//
// A provider identity writes nothing else of these kinds, and nothing of
// another provider's grants and Volumes: RBAC gives it every one of its kind.
// It creates and deletes none and writes no spec. Beside the status it
// changes of a grant and a Volume its own finalizer, and of its VolumePool the
// labels, its topology. Of a Volume's status it leaves the holder and the epoch
// counter alone, as they are central's. Nothing is created carrying a provider-owned fact, and a Volume
// without any status. Who else writes a grant or a Volume (central's controllers, a
// cell's broker, an operator) is not decided here.
//
// Whose a grant is differs, as the libraries differ. A NetworkAttachment is the
// provider's that its spec.pluginRef names by name and UID: a plugin registered
// again under the name is another provider, and the networkprovider serves no
// grant of the earlier one. It only says so on the grant, so that much is
// admitted: Ready=False. A Volume and a VolumeAttachment are the provider's
// that their pool, by name, registers now: the volumeprovider goes on serving
// and releasing the volumes of a pool that was created again. Neither has a
// provider while the object that registers it is gone.
//
// A VolumePool or NetworkPlugin is created only by a caller that may also
// update the one of that name. RBAC cannot restrict a plain create by name
// (the name is in the body), so an installer whose Role names its one
// registration, but grants create without a name, registers no other. The
// provider Leases, which kube-apiserver serves, follow the same rule
// through the chart's ValidatingAdmissionPolicy.
//
// A provider that declared an exclusion guarantee (a report's
// status.exclusionGuarantee Provided) cannot withdraw it while it has
// outstanding obligations (a Fence naming it an enforcer) or dependent
// grants.
//
// What stands in for a provider's own proof is guarded the other way: the
// annotation runtimev1alpha1.AnnotationHostExclusionConfirmed on a Fence, the
// word that a lost host cannot write any more, comes only from an operator
// (M5 contracts, 12.4). That is a caller authorized for VerbConfirmExclusion on
// the Fence, and neither a provider nor a cell. No role of the chart has the
// verb, central's controllers' included.
//
// The order to recover a Machine (compute.AnnotationRecover) or to give it a new
// place (compute.AnnotationReschedule) is an operator's too, as it passes whatever
// holds a recovery back: setting or changing it takes VerbRecover on the Machine.
// Whoever may edit the Machine may leave it as it is, or remove it.
package providerprincipal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	apiequality "k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apiserver/pkg/admission"
	"k8s.io/apiserver/pkg/admission/initializer"
	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
	"sigs.k8s.io/structured-merge-diff/v6/fieldpath"

	"github.com/ectobase/ectobase/api/compute"
	"github.com/ectobase/ectobase/api/networking"
	runtimeapi "github.com/ectobase/ectobase/api/runtime"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/api/storage"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/centralcell"
	"github.com/ectobase/ectobase/internal/fieldallow"
)

// PluginName is the admission plugin's name.
const PluginName = "ProviderWrites"

// principalPrefix is the user name prefix of every provider identity.
const principalPrefix = "system:serviceaccount:" + runtimev1alpha1.ProviderNamespace + ":"

// VerbConfirmExclusion is the RBAC verb on fences (runtime.ectobase.dev) that
// lets an operator confirm a lost host's exclusion. A cluster admin has it.
const VerbConfirmExclusion = "confirm-exclusion"

// VerbRecover is the RBAC verb on machines (compute.ectobase.dev) that lets an
// operator order the recovery of a Machine, or a new place for it. A cluster admin has it.
const VerbRecover = "recover"

// PrincipalGroup is the group of the providers' ServiceAccounts.
const PrincipalGroup = "system:serviceaccounts:" + runtimev1alpha1.ProviderNamespace

// Identity is a provider's identity: a ServiceAccount of the providers'
// namespace by name and UID.
type Identity struct {
	Name string
	UID  types.UID
}

// IdentityOf returns the provider identity u is, and whether u is one at
// all. Any member of PrincipalGroup is (a certificate's O, an impersonated
// group): one whose name names no ServiceAccount of the namespace is the
// identity of no provider and matches no registration.
func IdentityOf(u user.Info) (Identity, bool) {
	if u == nil {
		return Identity{}, false
	}
	if name, ok := strings.CutPrefix(u.GetName(), principalPrefix); ok && name != "" {
		return Identity{Name: name, UID: types.UID(u.GetUID())}, true
	}
	return Identity{}, slices.Contains(u.GetGroups(), PrincipalGroup)
}

// Registration is a provider object as stored: its UID, and the identity
// registered on it (nil: none).
type Registration struct {
	UID      types.UID
	Identity *Identity
}

// Lookup reads provider objects and obligations past every cache.
type Lookup interface {
	// VolumePool and NetworkPlugin return the provider object named name,
	// nil if there is none.
	VolumePool(ctx context.Context, name string) (*Registration, error)
	NetworkPlugin(ctx context.Context, name string) (*Registration, error)
	// Obligations names one outstanding obligation or dependent grant of
	// the provider (kind, name), "" if it has none.
	Obligations(ctx context.Context, kind runtimeapi.ProviderKind, name string) (string, error)
}

// Plugin is the admission plugin.
type Plugin struct {
	*admission.Handler
	lookup Lookup
	authz  authorizer.Authorizer
}

var (
	_ admission.ValidationInterface     = &Plugin{}
	_ admission.InitializationValidator = &Plugin{}
	_ initializer.WantsAuthorizer       = &Plugin{}
)

// New returns the plugin, without its lookup: Initializer gives it.
func New() *Plugin {
	return &Plugin{Handler: admission.NewHandler(admission.Create, admission.Update, admission.Delete)}
}

// Register registers the plugin (for the builder's WithAdmissionPlugin).
func Register(plugins *admission.Plugins) {
	plugins.Register(PluginName, func(io.Reader) (admission.Interface, error) { return New(), nil })
}

// SetAuthorizer gives the plugin the server's authorizer.
func (p *Plugin) SetAuthorizer(a authorizer.Authorizer) { p.authz = a }

// ValidateInitialization fails while the plugin has no lookup or no
// authorizer.
func (p *Plugin) ValidateInitialization() error {
	if p.lookup == nil {
		return errors.New(PluginName + " has no lookup")
	}
	if p.authz == nil {
		return errors.New(PluginName + " has no authorizer")
	}
	return nil
}

// Initializer gives the plugin its lookup.
type Initializer struct{ Lookup Lookup }

// Initialize sets p's lookup if p is the plugin.
func (i Initializer) Initialize(p admission.Interface) {
	if c, ok := p.(*Plugin); ok {
		c.lookup = i.Lookup
	}
}

// guarded are the resources that a provider identity writes under the rules of
// providerWrite only.
var guarded = map[string]bool{
	storage.Resource("volumes").String():                 true,
	runtimeapi.Resource("volumeattachments").String():    true,
	runtimeapi.Resource("networkattachments").String():   true,
	runtimeapi.Resource("hostproviderstatuses").String(): true,
	storage.Resource("volumepools").String():             true,
	networking.Resource("networkplugins").String():       true,
	runtimeapi.Resource("fences").String():               true,
}

// Validate decides a write of a provider-owned fact, and every write of a
// provider identity to a guarded resource.
func (p *Plugin) Validate(ctx context.Context, a admission.Attributes, _ admission.ObjectInterfaces) error {
	caller, isProvider := IdentityOf(a.GetUserInfo())
	gr := a.GetResource().GroupResource()
	if gr.Group == "" && gr.Resource == "" {
		return nil
	}
	sub, op := a.GetSubresource(), a.GetOperation()
	w := write{p: p, ctx: ctx, caller: caller, provider: isProvider, cell: isCell(a.GetUserInfo())}
	var err error
	if isProvider && guarded[gr.String()] {
		err = w.providerWrite(gr.String(), sub, op, a.GetObject(), a.GetOldObject())
	}
	if err == nil {
		switch op {
		case admission.Create:
			if err = createdBare(a.GetObject()); err == nil && registrations[gr.String()] && sub == "" {
				err = p.mayRegister(ctx, a)
			}
			if err == nil {
				err = w.recovery(a)
			}
		case admission.Update:
			if err = w.update(sub, a.GetObject(), a.GetOldObject()); err == nil && sub == "" {
				err = w.confirmation(a)
			}
			if err == nil {
				err = w.recovery(a)
			}
		}
	}
	if err == nil {
		return nil
	}
	if _, ok := err.(apierrors.APIStatus); ok {
		return err // a failed read: 5xx, never a decision
	}
	return admission.NewForbidden(a, err)
}

// registrations are the resources that register a provider.
var registrations = map[string]bool{
	storage.Resource("volumepools").String():       true,
	networking.Resource("networkplugins").String(): true,
}

// mayRegister admits a registration's create only from a caller authorized
// to update the object of that name.
func (p *Plugin) mayRegister(ctx context.Context, a admission.Attributes) error {
	gvr := a.GetResource()
	decision, _, err := p.authz.Authorize(ctx, authorizer.AttributesRecord{
		User: a.GetUserInfo(), Verb: "update", ResourceRequest: true,
		APIGroup: gvr.Group, APIVersion: gvr.Version, Resource: gvr.Resource, Name: a.GetName(),
	})
	switch {
	case decision == authorizer.DecisionAllow:
		return nil
	case err != nil:
		return apierrors.NewInternalError(fmt.Errorf("authorizing the registration of %s %s: %w", gvr.Resource, a.GetName(), err))
	}
	return fmt.Errorf("only a caller that may update %s %s registers it", gvr.Resource, a.GetName())
}

// confirmation admits a change of a Fence's confirmation annotation, its removal
// included, only from an operator. A status write cannot change it: that keeps
// the stored metadata.
func (w write) confirmation(a admission.Attributes) error {
	cur, ok := a.GetObject().(*runtimeapi.Fence)
	if !ok {
		return nil
	}
	old, ok := a.GetOldObject().(*runtimeapi.Fence)
	if !ok {
		return errors.New("the stored object is no Fence")
	}
	const annotation = runtimev1alpha1.AnnotationHostExclusionConfirmed
	was, had := old.Annotations[annotation]
	if is, has := cur.Annotations[annotation]; is == was && has == had {
		return nil
	}
	if w.provider || w.cell {
		return fmt.Errorf("%s is an operator's word, never a provider's or a cell's", annotation)
	}
	return w.operator(a, VerbConfirmExclusion, annotation)
}

// recovery admits a new or changed order to recover or reschedule a Machine only from
// an operator. One that stays or goes is no order.
func (w write) recovery(a admission.Attributes) error {
	cur, ok := a.GetObject().(*compute.Machine)
	if !ok {
		return nil
	}
	old, _ := a.GetOldObject().(*compute.Machine)
	for _, order := range []string{compute.AnnotationRecover, compute.AnnotationReschedule} {
		asks, has := cur.Annotations[order]
		if !has {
			continue
		}
		if old != nil {
			if asked, had := old.Annotations[order]; had && asked == asks {
				continue
			}
		}
		if err := w.operator(a, VerbRecover, order); err != nil {
			return err
		}
	}
	return nil
}

// operator admits a write of annotation, an operator's word, from a caller
// authorized for verb on the object.
func (w write) operator(a admission.Attributes, verb, annotation string) error {
	gvr := a.GetResource()
	decision, _, err := w.p.authz.Authorize(w.ctx, authorizer.AttributesRecord{
		User: a.GetUserInfo(), Verb: verb, ResourceRequest: true, Namespace: a.GetNamespace(),
		APIGroup: gvr.Group, APIVersion: gvr.Version, Resource: gvr.Resource, Name: a.GetName(),
	})
	switch {
	case decision == authorizer.DecisionAllow:
		return nil
	case err != nil:
		return apierrors.NewInternalError(fmt.Errorf("authorizing %s on %s %s: %w", verb, gvr.Resource, a.GetName(), err))
	}
	return fmt.Errorf("%s is an operator's word: it takes the verb %s on %s", annotation, verb, gvr.Resource)
}

func isCell(u user.Info) bool {
	_, ok := centralcell.CellOf(u)
	return ok
}

// write is one request's decision.
type write struct {
	p        *Plugin
	ctx      context.Context
	caller   Identity
	provider bool
	cell     bool
}

// providerWrite: a provider identity only updates the status of a guarded
// resource, of a VolumePool also its labels, and of a grant and a Volume also
// its own finalizer. A grant is judged here; update judges whose status any
// other is.
func (w write) providerWrite(gr, sub string, op admission.Operation, cur, old runtime.Object) error {
	if op != admission.Update {
		return fmt.Errorf("a provider identity does not %s %s", strings.ToLower(string(op)), gr)
	}
	var own error
	var finalizer string
	switch o := old.(type) {
	case *runtimeapi.VolumeAttachment:
		own, finalizer = w.volumeGrant(o), storagev1alpha1.FinalizerVolumeProvider
	case *runtimeapi.NetworkAttachment:
		own, finalizer = w.networkGrant(sub, o, cur), runtimev1alpha1.FinalizerNetworkProvider
	case *storage.Volume:
		own, finalizer = w.ownVolume(o), storagev1alpha1.FinalizerVolumeProvider
		if c, ok := cur.(*storage.Volume); ok && own == nil {
			own = keepsHolder(o, c)
		}
	case *storage.VolumePool:
		if c, ok := cur.(*storage.VolumePool); ok && sub == "" {
			return w.poolLabels(o, c)
		}
	}
	switch {
	case own != nil:
		return own
	case sub == "status":
		return nil
	case sub == "" && finalizer != "":
		return ownFinalizer(old, cur, finalizer)
	}
	return fmt.Errorf("a provider identity writes only the status of %s", gr)
}

// keepsHolder refuses a provider's change of who has a Volume, and of its epoch counter.
// Central decides by them which Machine gets an attachment, and nothing ever lowers the
// counter.
func keepsHolder(old, cur *storage.Volume) error {
	if old.Status.AttachmentEpoch != cur.Status.AttachmentEpoch {
		return errors.New("a provider identity does not write status.attachmentEpoch: central counts the epochs of a Volume")
	}
	if !apiequality.Semantic.DeepEqual(old.Status.Holder, cur.Status.Holder) {
		return errors.New("a provider identity does not write status.holder: central says which Machine has a Volume")
	}
	return nil
}

// networkGrant admits the provider that na, as stored, names. The one registered now
// under the name of another registration, or of the provider label if na names none, may
// say that nobody serves na, and nothing else (networkprovider, refuse).
func (w write) networkGrant(sub string, na *runtimeapi.NetworkAttachment, cur runtime.Object) error {
	name, uid := na.Labels[runtimev1alpha1.LabelProvider], types.UID("")
	if ref := na.Spec.PluginRef; ref != nil {
		name, uid = ref.Name, ref.UID
	}
	what := "NetworkPlugin " + name
	reg, err := w.p.lookup.NetworkPlugin(w.ctx, name)
	if err != nil {
		return err
	}
	if reg == nil {
		return fmt.Errorf("%s does not exist: no provider writes its grants", what)
	}
	if err := w.is(reg, what); err != nil || reg.UID == uid {
		return err
	}
	if c, ok := cur.(*runtimeapi.NetworkAttachment); ok && sub == "status" && meta.IsStatusConditionFalse(c.Status.Conditions, runtimev1alpha1.ConditionReady) {
		want := na.DeepCopy()
		want.Status.Conditions = fieldallow.WithConditions(na.Status.Conditions, c.Status.Conditions, runtimev1alpha1.ConditionReady)
		if fieldallow.SameAfter(want, c) {
			return nil
		}
	}
	return fmt.Errorf("%s is %s, not the provider %q that the grant names: it only reports %s=False on it", what, reg.UID, uid, runtimev1alpha1.ConditionReady)
}

// volumeGrant admits the provider of the pool that va, as stored, names, or that its
// label does while the pool was not known yet when va was made.
func (w write) volumeGrant(va *runtimeapi.VolumeAttachment) error {
	pool := va.Labels[storagev1alpha1.LabelVolumePool]
	if ref := va.Spec.StorageProviderRef; ref != nil {
		pool = ref.Name
	}
	return w.ofPool(pool, "grant")
}

// ownFinalizer admits a write that adds or removes finalizer, and changes
// nothing else of old.
func ownFinalizer(old, cur runtime.Object, finalizer string) error {
	want := old.DeepCopyObject()
	w, o, c := want.(metav1.Object), old.(metav1.Object), cur.(metav1.Object)
	if _, twice := fieldallow.Twice(c.GetFinalizers()); !twice {
		if _, only := fieldallow.OnlyFinalizer(o.GetFinalizers(), c.GetFinalizers(), finalizer); only {
			w.SetFinalizers(c.GetFinalizers())
		}
	}
	if !fieldallow.SameAfter(want, cur) {
		return fmt.Errorf("a provider identity changes only its own finalizer, %s, and the status", finalizer)
	}
	return fieldallow.Ownership(o, c, []fieldpath.Path{fieldallow.FinalizerPath(finalizer)})
}

// poolLabels admits a provider identity's write of its VolumePool's
// labels, and of nothing else of it.
func (w write) poolLabels(old, cur *storage.VolumePool) error {
	if err := w.is(registrationOf(old.UID, old.Spec.IdentityRef), "VolumePool "+old.Name); err != nil {
		return err
	}
	want := old.DeepCopy()
	want.Labels = cur.Labels
	if !fieldallow.SameAfter(want, cur) {
		return errors.New("a provider identity changes only its VolumePool's labels")
	}
	labels := []fieldpath.Path{fieldallow.Path("metadata", "labels")}
	if len(old.ManagedFields) > 0 {
		return fieldallow.Ownership(old, cur, labels)
	}
	// A registration stored without managed fields (created without a field,
	// filled in by an update) gets them at its first server-side apply, which
	// is its provider's: the server records everything stored so far as
	// managed by before-first-apply. That takes no field from anyone.
	applied := cur.DeepCopy()
	applied.ManagedFields = slices.DeleteFunc(applied.ManagedFields, func(e metav1.ManagedFieldsEntry) bool {
		return e.Manager == beforeFirstApply && e.Operation == metav1.ManagedFieldsOperationUpdate && e.Subresource == ""
	})
	return fieldallow.Ownership(old, applied, labels)
}

// beforeFirstApply is the manager to which server-side apply attributes the
// fields of an object that had no managed fields (structured-merge-diff's
// skip-non-applied manager in k8s.io/apimachinery).
const beforeFirstApply = "before-first-apply"

// createdBare: nothing is created carrying a provider-owned fact; the
// provider writes it afterwards, as itself. A Volume has no status at all then,
// so that no user sets where its epochs start, on which pool it is, or that it is ready.
func createdBare(cur runtime.Object) error {
	switch c := cur.(type) {
	case *runtimeapi.HostProviderStatus:
		if !apiequality.Semantic.DeepEqual(c.Status, runtimeapi.HostProviderStatusStatus{}) {
			return errors.New("a report is created without a status: its provider writes it")
		}
	case *storage.VolumePool:
		if !apiequality.Semantic.DeepEqual(c.Status, storage.VolumePoolStatus{}) {
			return errors.New("a VolumePool is created without a status: its provider writes it")
		}
	case *networking.NetworkPlugin:
		if !apiequality.Semantic.DeepEqual(c.Status, networking.NetworkPluginStatus{}) {
			return errors.New("a NetworkPlugin is created without a status: its provider writes it")
		}
	case *runtimeapi.Fence:
		if len(c.Status.Enforcers) > 0 {
			return errors.New("a Fence is created without enforcer entries: each enforcer writes its own")
		}
		if metav1.HasAnnotation(c.ObjectMeta, runtimev1alpha1.AnnotationHostExclusionConfirmed) {
			return fmt.Errorf("a Fence is created without %s: an operator sets it, once the host is excluded", runtimev1alpha1.AnnotationHostExclusionConfirmed)
		}
	case *storage.Volume:
		if !apiequality.Semantic.DeepEqual(c.Status, storage.VolumeStatus{}) {
			return errors.New("a Volume is created without a status: central and its pool's provider write it")
		}
	}
	return nil
}

// update decides the provider-owned facts an update changes.
func (w write) update(sub string, cur, old runtime.Object) error {
	if sub != "status" {
		// A main-resource write keeps the stored status (CopyStatusTo).
		return nil
	}
	switch c := cur.(type) {
	case *runtimeapi.HostProviderStatus:
		o, ok := old.(*runtimeapi.HostProviderStatus)
		if !ok {
			return errors.New("the stored object is no HostProviderStatus")
		}
		return w.report(o, c)
	case *storage.VolumePool:
		o, ok := old.(*storage.VolumePool)
		if !ok {
			return errors.New("the stored object is no VolumePool")
		}
		return w.is(registrationOf(o.UID, o.Spec.IdentityRef), "VolumePool "+o.Name)
	case *networking.NetworkPlugin:
		o, ok := old.(*networking.NetworkPlugin)
		if !ok {
			return errors.New("the stored object is no NetworkPlugin")
		}
		ref := o.Spec.IdentityRef
		return w.is(&Registration{UID: o.UID, Identity: &Identity{Name: ref.Name, UID: ref.UID}}, "NetworkPlugin "+o.Name)
	case *runtimeapi.Fence:
		o, ok := old.(*runtimeapi.Fence)
		if !ok {
			return errors.New("the stored object is no Fence")
		}
		return w.fence(o, c)
	case *storage.Volume:
		o, ok := old.(*storage.Volume)
		if !ok {
			return errors.New("the stored object is no Volume")
		}
		return w.volume(o, c)
	}
	return nil
}

// report admits a report's status from the identity its provider object
// registers, the object being the one providerRef names by name and UID;
// a MachineRuntime report's only from a cell (the broker's reflection,
// which CellPrincipalWrites decides). A declared exclusion guarantee is
// not withdrawn while the provider has obligations.
func (w write) report(old, cur *runtimeapi.HostProviderStatus) error {
	ref := cur.Spec.ProviderRef
	what := string(ref.Kind) + " " + ref.Name
	var reg *Registration
	var err error
	switch ref.Kind {
	case runtimeapi.ProviderMachineRuntime:
		if !w.cell {
			return errors.New("a machine runtime's report is reflected into central by its cell's broker only")
		}
		return nil
	case runtimeapi.ProviderVolumePool:
		reg, err = w.p.lookup.VolumePool(w.ctx, ref.Name)
	case runtimeapi.ProviderNetworkPlugin:
		reg, err = w.p.lookup.NetworkPlugin(w.ctx, ref.Name)
	default:
		return fmt.Errorf("a report of a provider of kind %q", ref.Kind)
	}
	if err != nil {
		return err
	}
	switch {
	case reg == nil:
		return fmt.Errorf("%s does not exist: its reports are no longer written", what)
	case reg.UID != ref.UID:
		return fmt.Errorf("%s is %s, not the provider %s the report names: a recreated provider writes its own reports", what, reg.UID, ref.UID)
	}
	if err := w.is(reg, what); err != nil {
		return err
	}
	if old.Status.ExclusionGuarantee == runtimeapi.ExclusionProvided && cur.Status.ExclusionGuarantee != runtimeapi.ExclusionProvided {
		ob, err := w.p.lookup.Obligations(w.ctx, ref.Kind, ref.Name)
		if err != nil {
			return err
		}
		if ob != "" {
			return fmt.Errorf("%s declared an exclusion guarantee and cannot withdraw it while it has %s", what, ob)
		}
	}
	return nil
}

// fence admits a change of a Fence's enforcer entries only from each
// entry's enforcer, and a provider identity changes nothing else.
func (w write) fence(old, cur *runtimeapi.Fence) error {
	if w.provider && !apiequality.Semantic.DeepEqual(old.Status.Conditions, cur.Status.Conditions) {
		return errors.New("a provider identity writes only its own enforcer entry of a Fence")
	}
	for _, name := range changedEnforcers(old.Status.Enforcers, cur.Status.Enforcers) {
		var reg *Registration
		var err error
		if pool, ok := strings.CutPrefix(name, runtimev1alpha1.VolumePoolEnforcerPrefix); ok {
			reg, err = w.p.lookup.VolumePool(w.ctx, pool)
		} else {
			reg, err = w.p.lookup.NetworkPlugin(w.ctx, name)
		}
		if err != nil {
			return err
		}
		if reg == nil {
			return fmt.Errorf("enforcer %s has no provider object: its entry is no longer written", name)
		}
		if err := w.is(reg, "enforcer "+name); err != nil {
			return err
		}
	}
	return nil
}

// changedEnforcers names every enforcer entry added, removed or changed.
func changedEnforcers(old, cur []runtimeapi.FenceEnforcerStatus) []string {
	byName := func(es []runtimeapi.FenceEnforcerStatus) map[string]runtimeapi.FenceEnforcerStatus {
		m := map[string]runtimeapi.FenceEnforcerStatus{}
		for _, e := range es {
			m[e.Name] = e
		}
		return m
	}
	o, c := byName(old), byName(cur)
	var changed []string
	for name, e := range c {
		if prev, ok := o[name]; !ok || prev != e {
			changed = append(changed, name)
		}
	}
	for name := range o {
		if _, ok := c[name]; !ok {
			changed = append(changed, name)
		}
	}
	slices.Sort(changed)
	return changed
}

// volume admits a change of a Volume's FenceIntegrity condition only from its
// pool's provider. What else a provider writes of a Volume, providerWrite judges.
func (w write) volume(old, cur *storage.Volume) error {
	if apiequality.Semantic.DeepEqual(integrity(old), integrity(cur)) {
		return nil
	}
	return w.ownVolume(old)
}

// ownVolume admits the provider of the pool that v, as stored, is on.
func (w write) ownVolume(v *storage.Volume) error {
	pool := v.Labels[storagev1alpha1.LabelVolumePool]
	if ref := v.Status.VolumePoolRef; ref != nil {
		pool = ref.Name
	}
	return w.ofPool(pool, "Volume")
}

// ofPool admits the identity that the VolumePool pool, which a what is on, registers now.
func (w write) ofPool(pool, what string) error {
	if pool == "" {
		return fmt.Errorf("the %s is on no pool: no provider writes it", what)
	}
	reg, err := w.p.lookup.VolumePool(w.ctx, pool)
	if err != nil {
		return err
	}
	if reg == nil {
		return fmt.Errorf("VolumePool %s does not exist: no provider writes its Volumes and grants", pool)
	}
	return w.is(reg, "VolumePool "+pool)
}

func isIntegrity(c metav1.Condition) bool { return c.Type == storagev1alpha1.ConditionFenceIntegrity }

func integrity(v *storage.Volume) []metav1.Condition {
	var out []metav1.Condition
	for _, c := range v.Status.Conditions {
		if isIntegrity(c) {
			out = append(out, c)
		}
	}
	return out
}

func registrationOf(uid types.UID, ref *storage.ProviderIdentityReference) *Registration {
	r := &Registration{UID: uid}
	if ref != nil {
		r.Identity = &Identity{Name: ref.Name, UID: ref.UID}
	}
	return r
}

// is admits the caller iff it is the identity reg registers, by name and
// UID: an unregistered provider, an unknown identity, a ServiceAccount
// recreated under the name and a replaced registration are refused.
func (w write) is(reg *Registration, what string) error {
	switch id := reg.Identity; {
	case !w.provider:
		return fmt.Errorf("only the provider identity %s registers writes this", what)
	case id == nil:
		return fmt.Errorf("%s registers no provider identity", what)
	case w.caller.Name != id.Name:
		return fmt.Errorf("%s's provider identity is %s, not %s", what, id.Name, w.caller.Name)
	case w.caller.UID == "" || w.caller.UID != id.UID:
		return fmt.Errorf("%s's provider identity %s is the ServiceAccount of UID %s, not %q", what, id.Name, id.UID, w.caller.UID)
	}
	return nil
}
