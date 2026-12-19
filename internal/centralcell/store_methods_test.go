// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package centralcell

import (
	"reflect"
	goruntime "runtime"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/util/sets"
	genericregistry "k8s.io/apiserver/pkg/registry/generic/registry"
)

// TestStoreMethods: every exported method of the embedded
// genericregistry.Store is either overridden by Store (it returns or changes
// an object) or reviewed as passing nothing of an object through. A new
// method in a k8s.io/apiserver upgrade fails this test until it is decided.
func TestStoreMethods(t *testing.T) {
	overridden := sets.New("Get", "List", "Watch", "Create", "Update", "Delete", "DeleteCollection", "GetCorruptObjDeleter")
	reviewed := sets.New(
		"CompleteWithOptions", "ConvertToTable", "DeleteReturnsDeletedObject", "Destroy", "GetCreateStrategy",
		"GetDeleteStrategy", "GetResetFields", "GetSingularName", "GetUpdateStrategy", "ListPredicate",
		"NamespaceScoped", "New", "NewList", "ReadinessCheck", "StorageVersion", "WatchPredicate",
	)
	store := reflect.TypeOf(&genericregistry.Store{})
	own := reflect.TypeOf(&Store{})
	for i := range store.NumMethod() {
		m := store.Method(i).Name
		switch {
		case overridden.Has(m):
			om, _ := own.MethodByName(m)
			fn := goruntime.FuncForPC(om.Func.Pointer())
			if file, _ := fn.FileLine(fn.Entry()); !strings.HasSuffix(file, "/centralcell/store.go") {
				t.Errorf("Store must override %s (it comes from %s)", m, file)
			}
		case !reviewed.Has(m):
			t.Errorf("genericregistry.Store gained %s: decide whether the boundary must override it", m)
		}
	}
}
