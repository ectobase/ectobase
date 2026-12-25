// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package scenarios

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	"github.com/ectobase/ectobase/internal/sim/logs"
	"github.com/ectobase/ectobase/pkg/sim"
)

// state is what the APIs of central and of each cell hold now, a YAML file for each: every
// object of ectobase's, the Leases and the Events. Credentials are left out. An API that
// does not answer has no file.
func state(ctx context.Context, env *sim.Env) map[string][]byte {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	files := map[string][]byte{}
	scheme, err := newScheme()
	if err != nil {
		return files
	}
	look := func(name string, config *rest.Config) {
		if out := objectsOf(ctx, config, scheme); out != "" {
			files[name+".yaml"] = []byte(out)
		}
	}
	look("central", env.Central().Config())
	for _, c := range env.Cells() {
		look(c.Name(), c.Config())
	}
	return files
}

func objectsOf(ctx context.Context, config *rest.Config, scheme *runtime.Scheme) string {
	api, err := client.New(config, client.Options{Scheme: scheme})
	if err != nil {
		return ""
	}
	b, answered := &strings.Builder{}, false
	for _, kind := range kindsOf(scheme) {
		l := &unstructured.UnstructuredList{}
		l.SetGroupVersionKind(kind)
		err := api.List(ctx, l)
		if meta.IsNoMatchError(err) {
			continue
		}
		if err != nil {
			_, _ = fmt.Fprintf(b, "# %s: %s\n", kind.Kind, strings.ReplaceAll(err.Error(), "\n", " "))
			continue
		}
		answered = true
		for _, o := range l.Items {
			o.SetManagedFields(nil)
			withoutCredentials(o.Object)
			out, err := yaml.Marshal(o.Object)
			if err != nil {
				out = []byte("# " + err.Error() + "\n")
			}
			_, _ = fmt.Fprintf(b, "---\n%s", out)
		}
	}
	if !answered {
		return ""
	}
	return b.String()
}

// kindsOf are the lists of the kinds that state shows, in a fixed order.
func kindsOf(scheme *runtime.Scheme) []schema.GroupVersionKind {
	kinds := []schema.GroupVersionKind{coordinationv1.SchemeGroupVersion.WithKind("LeaseList"), corev1.SchemeGroupVersion.WithKind("EventList")}
	for kind := range scheme.AllKnownTypes() {
		if strings.HasSuffix(kind.Group, ".ectobase.dev") && strings.HasSuffix(kind.Kind, "List") && kind.Version != runtime.APIVersionInternal {
			kinds = append(kinds, kind)
		}
	}
	slices.SortFunc(kinds, func(a, b schema.GroupVersionKind) int { return strings.Compare(a.String(), b.String()) })
	return kinds
}

// withoutCredentials overwrites every field "credential" in v.
func withoutCredentials(v any) {
	switch v := v.(type) {
	case map[string]any:
		for key, value := range v {
			if key == "credential" {
				v[key] = "left out"
				continue
			}
			withoutCredentials(value)
		}
	case []any:
		for _, value := range v {
			withoutCredentials(value)
		}
	}
}

// keep is r with a copy of the environment's log and of the objects, if r is a FAIL or
// INCONCLUSIVE: both are gone when somebody reads the result.
func (r Result) keep(ctx context.Context, env *sim.Env) Result {
	if r.Outcome != Fail && r.Outcome != Inconclusive {
		return r
	}
	if r.state == nil {
		r.state = state(ctx, env)
	}
	dir, err := logs.Keep(env.Dir(), r.state)
	if err != nil {
		r.Reason += "\nkeeping the log and the objects: " + err.Error()
	}
	r.Kept = dir
	return r
}
