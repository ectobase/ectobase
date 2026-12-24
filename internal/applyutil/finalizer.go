// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// dropAttempts bounds the patches DropFinalizer sends for one finalizer.
const dropAttempts = 5

// ErrChanged is returned by a drop guarded by IfUnchanged when the object
// still carries the finalizer but changed since it was read.
var ErrChanged = errors.New("the object changed since it was read")

// DropOption configures DropFinalizer.
type DropOption func(*dropOptions)

type dropOptions struct {
	unchanged bool
	// annotation, when its key is set, is added in the same patch, and
	// without, if the object has them, are removed.
	annotation [2]string
	without    []string
}

// IfUnchanged guards the drop by the resourceVersion the object was read at
// as well: a drop from an object changed since then returns an error
// wrapping ErrChanged, and is not retried. On success the object records
// the resourceVersion the patch answered with.
func IfUnchanged() DropOption {
	return func(o *dropOptions) { o.unchanged = true }
}

// WithAnnotation sets the annotation key to value in the same patch that
// drops the finalizer: the object never shows the one without the other.
func WithAnnotation(key, value string) DropOption {
	return func(o *dropOptions) { o.annotation = [2]string{key, value} }
}

// WithoutAnnotations removes the annotations keys in the same patch.
func WithoutAnnotations(keys ...string) DropOption {
	return func(o *dropOptions) { o.without = keys }
}

// DropFinalizer removes finalizer from obj, and nothing else: a JSON patch
// that tests obj's UID and the entry at the index it removes. obj must be a
// typed object with its UID set.
//
// Finalizers are put on by server-side apply, but never dropped by one. An
// apply that removes the last metadata.finalizers item its manager owns,
// when no other manager owns any, removes the whole list, the entries
// nobody owns with it: the apiserver adds foregroundDeletion and orphan on
// delete under no manager, so such an apply would let a foreground deletion
// end before its dependents are gone, or have an orphaning deletion delete
// them. Removing the item also removes it from every manager's managed
// fields, so a later apply by the manager that owned it puts it on again.
//
// A patch whose test fails (422) or that conflicts makes it read obj again
// from reader, which should read past any cache, and retry at the entry's
// new index, up to a bound. An object gone, re-created under its name with
// another UID, or without the finalizer is done: it returns nil. The entry
// is removed whoever owns it, so it also drops a finalizer on behalf of
// another party.
//
// On success obj no longer lists the finalizer.
func DropFinalizer(ctx context.Context, c client.Client, reader client.Reader, obj client.Object, finalizer string, opts ...DropOption) error {
	return patchHeld(ctx, c, reader, obj, finalizer, true, opts...)
}

// AnnotateHeld makes the changes of opts to obj's annotations as DropFinalizer
// does, but keeps finalizer: only while obj carries it.
func AnnotateHeld(ctx context.Context, c client.Client, reader client.Reader, obj client.Object, finalizer string, opts ...DropOption) error {
	return patchHeld(ctx, c, reader, obj, finalizer, false, opts...)
}

func patchHeld(ctx context.Context, c client.Client, reader client.Reader, obj client.Object, finalizer string, drop bool, opts ...DropOption) error {
	doing := "annotating with"
	if drop {
		doing = "dropping"
	}
	var o dropOptions
	for _, opt := range opts {
		opt(&o)
	}
	if reader == nil {
		reader = c
	}
	if obj.GetUID() == "" {
		return fmt.Errorf("%s the finalizer %s of %s: the object has no UID", doing, finalizer, obj.GetName())
	}
	cur := obj
	var last error
	for attempt := range dropAttempts {
		if attempt > 0 {
			fresh, err := reread(ctx, reader, obj)
			if err != nil {
				return fmt.Errorf("%s the finalizer %s of %s: %w", doing, finalizer, obj.GetName(), err)
			}
			if fresh == nil || !controllerutil.ContainsFinalizer(fresh, finalizer) {
				controllerutil.RemoveFinalizer(obj, finalizer)
				return nil
			}
			if o.unchanged {
				return fmt.Errorf("%s the finalizer %s of %s: %w: %w", doing, finalizer, obj.GetName(), ErrChanged, last)
			}
			cur = fresh
		}
		i := slices.Index(cur.GetFinalizers(), finalizer)
		if i < 0 {
			return nil
		}
		rv := ""
		if o.unchanged {
			rv = cur.GetResourceVersion()
		}
		patch, err := heldPatch(cur, rv, i, finalizer, drop, &o)
		if err != nil {
			return err
		}
		target := newLike(obj)
		err = c.Patch(ctx, target, client.RawPatch(types.JSONPatchType, patch))
		switch {
		case err == nil:
			if drop {
				controllerutil.RemoveFinalizer(obj, finalizer)
			}
			ann := maps.Clone(obj.GetAnnotations())
			for _, key := range o.without {
				delete(ann, key)
			}
			if key := o.annotation[0]; key != "" {
				if ann == nil {
					ann = map[string]string{}
				}
				ann[key] = o.annotation[1]
			}
			obj.SetAnnotations(ann)
			if o.unchanged {
				obj.SetResourceVersion(target.GetResourceVersion())
			}
			return nil
		case apierrors.IsNotFound(err):
			return nil
		case apierrors.IsInvalid(err) || apierrors.IsConflict(err):
			last = err
		default:
			return fmt.Errorf("%s the finalizer %s of %s: %w", doing, finalizer, obj.GetName(), err)
		}
	}
	return fmt.Errorf("%s the finalizer %s of %s: %d attempts: %w", doing, finalizer, obj.GetName(), dropAttempts, last)
}

// heldPatch is the JSON patch to cur, an object of cur's UID that has finalizer
// at index i, and, when rv is set, at that resourceVersion: it removes the
// finalizer with drop, and changes the annotations as o says.
func heldPatch(cur client.Object, rv string, i int, finalizer string, drop bool, o *dropOptions) ([]byte, error) {
	uid := cur.GetUID()
	type op struct {
		Op    string `json:"op"`
		Path  string `json:"path"`
		Value any    `json:"value,omitempty"`
	}
	entry := fmt.Sprintf("/metadata/finalizers/%d", i)
	ops := []op{{Op: "test", Path: "/metadata/uid", Value: uid}}
	if rv != "" {
		ops = append(ops, op{Op: "test", Path: "/metadata/resourceVersion", Value: rv})
	}
	ops = append(ops, op{Op: "test", Path: entry, Value: finalizer})
	if drop {
		ops = append(ops, op{Op: "remove", Path: entry})
	}
	if key := o.annotation[0]; key != "" {
		if cur.GetAnnotations() == nil {
			// Only onto an object that has none: an add of the map replaces
			// one the read did not show.
			ops = append(ops,
				op{Op: "test", Path: "/metadata/annotations", Value: json.RawMessage("null")},
				op{Op: "add", Path: "/metadata/annotations", Value: map[string]string{key: o.annotation[1]}})
		} else {
			ops = append(ops, op{Op: "add", Path: "/metadata/annotations/" + jsonPointerEscape(key), Value: o.annotation[1]})
		}
	}
	for _, key := range o.without {
		if _, ok := cur.GetAnnotations()[key]; ok {
			ops = append(ops, op{Op: "remove", Path: "/metadata/annotations/" + jsonPointerEscape(key)})
		}
	}
	return json.Marshal(ops)
}

// jsonPointerEscape escapes s as one JSON pointer token (RFC 6901).
func jsonPointerEscape(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "~", "~0"), "/", "~1")
}

// reread reads obj's object again from reader: nil when it is gone or
// re-created under its name with another UID.
func reread(ctx context.Context, reader client.Reader, obj client.Object) (client.Object, error) {
	fresh := newLike(obj)
	if err := reader.Get(ctx, client.ObjectKeyFromObject(obj), fresh); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	if fresh.GetUID() != obj.GetUID() {
		return nil, nil
	}
	return fresh, nil
}

// newLike returns an empty object of obj's type and name: a read or a
// patch decodes into it with nothing of obj's left over.
func newLike(obj client.Object) client.Object {
	o := reflect.New(reflect.TypeOf(obj).Elem()).Interface().(client.Object)
	o.GetObjectKind().SetGroupVersionKind(obj.GetObjectKind().GroupVersionKind())
	o.SetNamespace(obj.GetNamespace())
	o.SetName(obj.GetName())
	return o
}
