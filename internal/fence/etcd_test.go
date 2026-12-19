// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fence

import (
	"context"
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apiserver/pkg/registry/generic"
	"k8s.io/apiserver/pkg/storage/storagebackend"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// etcdOf is a RESTOptionsGetter whose resources live on the etcd servers
// it names per resource.
type etcdOf map[string][]string

func (e etcdOf) GetRESTOptions(r schema.GroupResource, _ runtime.Object) (generic.RESTOptions, error) {
	return generic.RESTOptions{StorageConfig: &storagebackend.ConfigForResource{
		Config: storagebackend.Config{Transport: storagebackend.TransportConfig{ServerList: e[r.Resource]}}}}, nil
}

// The progress of several sources is one etcd's revision (the least of
// theirs, the highest current one): sources on different etcds have
// unrelated revisions, so Start refuses them.
func TestFollowerRefusesSourcesOnDifferentEtcds(t *testing.T) {
	src := func(resource string) Source {
		return Source{GroupResource: schema.GroupResource{Resource: resource},
			New: func() runtime.Object { return &runtimeapi.MachineInstance{} }, NewList: func() runtime.Object { return &runtimeapi.MachineInstanceList{} }}
	}
	f := NewFollower(NewTable(NewMetrics("test_etcds")), Hooks{})
	err := f.Start(context.Background(), etcdOf{"a": {"https://e1:2379"}, "b": {"https://e2:2379"}}, src("a"), src("b"))
	if err == nil || !strings.Contains(err.Error(), "one etcd") {
		t.Fatalf("sources on two etcds: %v", err)
	}
}
