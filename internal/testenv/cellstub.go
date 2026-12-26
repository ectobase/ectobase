// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package testenv

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// CellStub serves just enough of the API of the cell name for a provider to set up its
// manager: whose API it is, and which kinds it has. It returns the URL.
func CellStub(t *testing.T, name string, uid types.UID) string {
	gv := runtimev1alpha1.SchemeGroupVersion.String()
	identity := &runtimev1alpha1.CellIdentity{TypeMeta: metav1.TypeMeta{APIVersion: gv, Kind: "CellIdentity"}, ObjectMeta: metav1.ObjectMeta{Name: runtimev1alpha1.CellIdentityName},
		Spec: runtimev1alpha1.CellIdentitySpec{ComputeCellRef: runtimev1alpha1.CellObjectReference{Name: name, UID: uid}}}
	version := metav1.GroupVersionForDiscovery{GroupVersion: gv, Version: runtimev1alpha1.SchemeGroupVersion.Version}
	kinds := &metav1.APIResourceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIResourceList"}, GroupVersion: gv}
	for resource, kind := range map[string]string{"machineinstances": "MachineInstance", "volumeattachments": "VolumeAttachment", "networkattachments": "NetworkAttachment",
		"fences": "Fence", "hosts": "Host", "hostproviderstatuses": "HostProviderStatus"} {
		kinds.APIResources = append(kinds.APIResources, metav1.APIResource{Name: resource, Kind: kind, Namespaced: resource != "hosts" && resource != "hostproviderstatuses", Verbs: metav1.Verbs{"get", "list", "watch"}})
	}
	group := metav1.APIGroup{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIGroup"}, Name: runtimev1alpha1.SchemeGroupVersion.Group,
		Versions: []metav1.GroupVersionForDiscovery{version}, PreferredVersion: version}
	answers := map[string]any{
		"/apis/" + gv + "/cellidentities/" + runtimev1alpha1.CellIdentityName: identity,
		"/api":        &metav1.APIVersions{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIVersions"}},
		"/apis":       &metav1.APIGroupList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIGroupList"}, Groups: []metav1.APIGroup{group}},
		"/apis/" + gv: kinds,
	}
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		answer, ok := answers[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(api.Close)
	return api.URL
}
