// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package applyutil

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

const (
	ours   = "example.ectobase.dev/ours"
	theirs = "example.ectobase.dev/theirs"
)

// dropEnv is a fake cluster holding the ConfigMap cm, that answers a JSON
// patch whose test fails as the apiserver does (422 Invalid), and counts the
// patches and reads it served. before, when set, runs before each patch.
type dropEnv struct {
	c              client.WithWatch
	patches, reads int
	before         func(attempt int)
}

func newDropEnv(t *testing.T, cm *corev1.ConfigMap) *dropEnv {
	t.Helper()
	env := &dropEnv{}
	base := fake.NewClientBuilder().WithScheme(clientgoscheme.Scheme).WithObjects(cm).Build()
	env.c = interceptor.NewClient(base, interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
			env.reads++
			return c.Get(ctx, key, obj, opts...)
		},
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			env.patches++
			if env.before != nil {
				env.before(env.patches)
			}
			err := c.Patch(ctx, obj, patch, opts...)
			var status apierrors.APIStatus
			if err != nil && !errors.As(err, &status) {
				// The fake returns json-patch's own error; the apiserver
				// answers a patch that does not apply with 422.
				return apierrors.NewGenericServerResponse(http.StatusUnprocessableEntity, "patch", schema.GroupResource{Resource: "configmaps"}, obj.GetName(), err.Error(), 0, false)
			}
			return err
		},
	})
	return env
}

func (e *dropEnv) get(t *testing.T, name string) *corev1.ConfigMap {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := e.c.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: name}, cm); err != nil {
		t.Fatalf("reading %s: %v", name, err)
	}
	e.reads--
	return cm
}

func configMap(name string, uid types.UID, finalizers ...string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default", Name: name, UID: uid, Finalizers: finalizers,
	}}
}

func TestDropFinalizerRemovesOnlyItsEntry(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", theirs, ours, "kubernetes"))
	cm := env.get(t, "cm")
	if err := DropFinalizer(context.Background(), env.c, env.c, cm, ours); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	got := env.get(t, "cm").Finalizers
	if len(got) != 2 || got[0] != theirs || got[1] != "kubernetes" {
		t.Fatalf("finalizers = %v, want [%s kubernetes]", got, theirs)
	}
	if len(cm.Finalizers) != 2 {
		t.Fatalf("the caller's object still shows %v", cm.Finalizers)
	}
	if env.patches != 1 || env.reads != 0 {
		t.Fatalf("patches, reads = %d, %d; want 1, 0", env.patches, env.reads)
	}
}

func TestDropFinalizerAbsent(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", theirs))
	if err := DropFinalizer(context.Background(), env.c, env.c, env.get(t, "cm"), ours); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	if env.patches != 0 {
		t.Fatalf("patched %d times an object without the finalizer", env.patches)
	}
}

func TestDropFinalizerAbsentOnTheServer(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", theirs, ours))
	stale := env.get(t, "cm")
	live := env.get(t, "cm")
	live.Finalizers = []string{theirs}
	if err := env.c.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	if err := DropFinalizer(context.Background(), env.c, env.c, stale, ours); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	if got := env.get(t, "cm").Finalizers; len(got) != 1 || got[0] != theirs {
		t.Fatalf("finalizers = %v, want [%s]", got, theirs)
	}
	if env.patches != 1 || env.reads != 1 {
		t.Fatalf("patches, reads = %d, %d; want 1 failed patch, then 1 read", env.patches, env.reads)
	}
}

func TestDropFinalizerGone(t *testing.T) {
	env := newDropEnv(t, configMap("other", "u0"))
	if err := DropFinalizer(context.Background(), env.c, env.c, configMap("cm", "u1", ours), ours); err != nil {
		t.Fatalf("DropFinalizer on a gone object: %v", err)
	}
}

func TestDropFinalizerRecreated(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u2", ours))
	if err := DropFinalizer(context.Background(), env.c, env.c, configMap("cm", "u1", ours), ours); err != nil {
		t.Fatalf("DropFinalizer on a re-created object: %v", err)
	}
	if got := env.get(t, "cm").Finalizers; len(got) != 1 || got[0] != ours {
		t.Fatalf("the re-created object's finalizers = %v, want [%s]", got, ours)
	}
}

func TestDropFinalizerRetriesAMovedEntry(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", ours))
	stale := env.get(t, "cm")
	// Another party adds its finalizer in front of ours after the read.
	live := env.get(t, "cm")
	live.Finalizers = []string{theirs, ours}
	if err := env.c.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	if err := DropFinalizer(context.Background(), env.c, env.c, stale, ours); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	if got := env.get(t, "cm").Finalizers; len(got) != 1 || got[0] != theirs {
		t.Fatalf("finalizers = %v, want [%s]", got, theirs)
	}
	if env.patches != 2 || env.reads != 1 {
		t.Fatalf("patches, reads = %d, %d; want 2, 1", env.patches, env.reads)
	}
}

func TestDropFinalizerRetriesAConflict(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", ours))
	cm := env.get(t, "cm")
	conflicted := false
	base := env.c
	c := interceptor.NewClient(base, interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if !conflicted {
				conflicted = true
				return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("the object has been modified"))
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	})
	if err := DropFinalizer(context.Background(), c, c, cm, ours); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	if got := env.get(t, "cm").Finalizers; len(got) != 0 {
		t.Fatalf("finalizers = %v, want none", got)
	}
}

func TestDropFinalizerGivesUp(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", ours))
	calls := 0
	c := interceptor.NewClient(env.c, interceptor.Funcs{
		Patch: func(_ context.Context, _ client.WithWatch, obj client.Object, _ client.Patch, _ ...client.PatchOption) error {
			calls++
			return apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, obj.GetName(), errors.New("the object has been modified"))
		},
	})
	err := DropFinalizer(context.Background(), c, c, env.get(t, "cm"), ours)
	if !apierrors.IsConflict(err) {
		t.Fatalf("DropFinalizer = %v, want the last conflict", err)
	}
	if calls != dropAttempts {
		t.Fatalf("patched %d times, want %d", calls, dropAttempts)
	}
}

func TestDropFinalizerIfUnchanged(t *testing.T) {
	t.Run("current", func(t *testing.T) {
		env := newDropEnv(t, configMap("cm", "u1", ours, theirs))
		cm := env.get(t, "cm")
		before := cm.ResourceVersion
		if err := DropFinalizer(context.Background(), env.c, env.c, cm, ours, IfUnchanged()); err != nil {
			t.Fatalf("DropFinalizer: %v", err)
		}
		live := env.get(t, "cm")
		if len(live.Finalizers) != 1 || live.Finalizers[0] != theirs {
			t.Fatalf("finalizers = %v, want [%s]", live.Finalizers, theirs)
		}
		if cm.ResourceVersion == before || cm.ResourceVersion != live.ResourceVersion {
			t.Fatalf("the caller's resourceVersion = %s, want the patch's %s", cm.ResourceVersion, live.ResourceVersion)
		}
	})
	t.Run("changed", func(t *testing.T) {
		env := newDropEnv(t, configMap("cm", "u1", ours))
		stale := env.get(t, "cm")
		live := env.get(t, "cm")
		live.Labels = map[string]string{"changed": "yes"}
		if err := env.c.Update(context.Background(), live); err != nil {
			t.Fatal(err)
		}
		err := DropFinalizer(context.Background(), env.c, env.c, stale, ours, IfUnchanged())
		if !errors.Is(err, ErrChanged) {
			t.Fatalf("DropFinalizer = %v, want ErrChanged", err)
		}
		if got := env.get(t, "cm").Finalizers; len(got) != 1 {
			t.Fatalf("a changed object lost its finalizer: %v", got)
		}
		if env.patches != 1 {
			t.Fatalf("patched %d times, want 1: a guarded drop does not retry", env.patches)
		}
	})
	t.Run("changed, finalizer gone", func(t *testing.T) {
		env := newDropEnv(t, configMap("cm", "u1", ours, theirs))
		stale := env.get(t, "cm")
		live := env.get(t, "cm")
		live.Finalizers = []string{theirs}
		if err := env.c.Update(context.Background(), live); err != nil {
			t.Fatal(err)
		}
		if err := DropFinalizer(context.Background(), env.c, env.c, stale, ours, IfUnchanged()); err != nil {
			t.Fatalf("DropFinalizer = %v, want nil: the finalizer is already gone", err)
		}
	})
}

const note = "example.ectobase.dev/released"

// The annotation goes on in the patch that drops the finalizer, next to
// the annotations the object has, and only once.
func TestDropFinalizerWithAnnotation(t *testing.T) {
	cm := configMap("cm", "u1", theirs, ours)
	cm.Annotations = map[string]string{"keep": "me"}
	env := newDropEnv(t, cm)
	got := env.get(t, "cm")
	if err := DropFinalizer(context.Background(), env.c, env.c, got, ours, WithAnnotation(note, "true")); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	live := env.get(t, "cm")
	if len(live.Finalizers) != 1 || live.Finalizers[0] != theirs {
		t.Fatalf("finalizers = %v, want [%s]", live.Finalizers, theirs)
	}
	if live.Annotations[note] != "true" || live.Annotations["keep"] != "me" {
		t.Fatalf("annotations = %v, want %s=true next to keep=me", live.Annotations, note)
	}
	if got.Annotations[note] != "true" || env.patches != 1 {
		t.Fatalf("the caller's object shows %v after %d patches", got.Annotations, env.patches)
	}
}

// An object read without annotations gets the map; one whose annotations
// appeared since the read keeps them: the patch fails its test, and the
// retry adds the key alone.
func TestDropFinalizerWithAnnotationNeverReplacesTheMap(t *testing.T) {
	env := newDropEnv(t, configMap("cm", "u1", ours))
	stale := env.get(t, "cm")
	live := env.get(t, "cm")
	live.Annotations = map[string]string{"keep": "me"}
	if err := env.c.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
	if err := DropFinalizer(context.Background(), env.c, env.c, stale, ours, WithAnnotation(note, "true")); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	got := env.get(t, "cm")
	if len(got.Finalizers) != 0 || got.Annotations[note] != "true" || got.Annotations["keep"] != "me" {
		t.Fatalf("finalizers %v, annotations %v: want none, and %s=true next to keep=me", got.Finalizers, got.Annotations, note)
	}
	if env.patches != 2 {
		t.Fatalf("patches = %d, want a failed one and its retry", env.patches)
	}

	fresh := configMap("bare", "u2", ours)
	env = newDropEnv(t, fresh)
	if err := DropFinalizer(context.Background(), env.c, env.c, env.get(t, "bare"), ours, WithAnnotation(note, "true")); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	if got := env.get(t, "bare"); got.Annotations[note] != "true" || len(got.Finalizers) != 0 {
		t.Fatalf("finalizers %v, annotations %v", got.Finalizers, got.Annotations)
	}
}

// AnnotateHeld and WithoutAnnotations: the annotations change in one patch, and
// the finalizer stays; the object without it takes nothing.
func TestAnnotateHeld(t *testing.T) {
	cm := configMap("cm", "u1", theirs, ours)
	cm.Annotations = map[string]string{"keep": "me", "old/1": "a", "old/2": "b"}
	env := newDropEnv(t, cm)
	got := env.get(t, "cm")
	annotate := func(obj client.Object) error {
		return AnnotateHeld(context.Background(), env.c, env.c, obj, ours, WithAnnotation(note, "true"), WithoutAnnotations("old/1", "old/2", "never/there"))
	}
	if err := annotate(got); err != nil {
		t.Fatalf("AnnotateHeld: %v", err)
	}
	want := map[string]string{"keep": "me", note: "true"}
	live := env.get(t, "cm")
	if !maps.Equal(live.Annotations, want) || !maps.Equal(got.Annotations, want) || env.patches != 1 {
		t.Fatalf("annotations: stored %v, the caller's %v, after %d patches, want %v after one", live.Annotations, got.Annotations, env.patches, want)
	}
	if !slices.Equal(live.Finalizers, []string{theirs, ours}) {
		t.Fatalf("finalizers = %v, want both kept", live.Finalizers)
	}

	// Let go of meanwhile: the object read before it changes no more.
	if err := DropFinalizer(context.Background(), env.c, env.c, env.get(t, "cm"), ours, WithoutAnnotations(note)); err != nil {
		t.Fatalf("DropFinalizer: %v", err)
	}
	if err := annotate(got); err != nil {
		t.Fatalf("AnnotateHeld once it is let go of: %v", err)
	}
	if live := env.get(t, "cm"); !maps.Equal(live.Annotations, map[string]string{"keep": "me"}) || !slices.Equal(live.Finalizers, []string{theirs}) {
		t.Fatalf("annotations %v, finalizers %v: want keep=me and [%s]", live.Annotations, live.Finalizers, theirs)
	}
}
