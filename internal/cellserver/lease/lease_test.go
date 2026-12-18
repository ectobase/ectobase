// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package lease

import (
	"strings"
	"testing"

	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/runtime/serializer"
	"k8s.io/utils/ptr"
)

func valid() *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ectobase-election", Name: "ectobase-broker.ectobase.dev"},
		Spec:       coordinationv1.LeaseSpec{HolderIdentity: ptr.To("broker-1"), LeaseDurationSeconds: ptr.To[int32](15)},
	}
}

func TestValidate(t *testing.T) {
	for name, tc := range map[string]struct {
		mutate  func(*coordinationv1.Lease)
		wantErr string
	}{
		"valid":                {mutate: func(*coordinationv1.Lease) {}},
		"no namespace":         {mutate: func(l *coordinationv1.Lease) { l.Namespace = "" }, wantErr: "metadata.namespace"},
		"name not a subdomain": {mutate: func(l *coordinationv1.Lease) { l.Name = "Bad_Name" }, wantErr: "metadata.name"},
		"zero duration":        {mutate: func(l *coordinationv1.Lease) { l.Spec.LeaseDurationSeconds = ptr.To[int32](0) }, wantErr: "spec.leaseDurationSeconds"},
		"negative transitions": {mutate: func(l *coordinationv1.Lease) { l.Spec.LeaseTransitions = ptr.To[int32](-1) }, wantErr: "spec.leaseTransitions"},
		"holder too long": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.HolderIdentity = ptr.To(strings.Repeat("h", maxHolderIdentityLength+1))
		}, wantErr: "spec.holderIdentity"},
		"preferred, no strategy": {mutate: func(l *coordinationv1.Lease) { l.Spec.PreferredHolder = ptr.To("x") }, wantErr: "spec.preferredHolder"},
		"preferred, empty strategy": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.Strategy = ptr.To(coordinationv1.CoordinatedLeaseStrategy(""))
			l.Spec.PreferredHolder = ptr.To("x")
		}, wantErr: "spec.preferredHolder"},
		"empty strategy": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.Strategy = ptr.To(coordinationv1.CoordinatedLeaseStrategy(""))
		}, wantErr: "spec.strategy"},
		"custom strategy": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.Strategy = ptr.To(coordinationv1.CoordinatedLeaseStrategy("example.com/Newest"))
		}},
		"custom strategy, not a qualified name": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.Strategy = ptr.To(coordinationv1.CoordinatedLeaseStrategy("example.com/a/b"))
		}, wantErr: "spec.strategy"},
		"unknown strategy": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.Strategy = ptr.To(coordinationv1.CoordinatedLeaseStrategy("Newest"))
		}, wantErr: "spec.strategy"},
		"known strategy, holder": {mutate: func(l *coordinationv1.Lease) {
			l.Spec.Strategy = ptr.To(coordinationv1.OldestEmulationVersion)
			l.Spec.PreferredHolder = ptr.To("x")
		}},
	} {
		t.Run(name, func(t *testing.T) {
			l := valid()
			tc.mutate(l)
			errs := validate(l)
			switch {
			case tc.wantErr == "" && len(errs) > 0:
				t.Fatalf("unexpected errors: %v", errs)
			case tc.wantErr != "" && (len(errs) == 0 || !strings.Contains(errs.ToAggregate().Error(), tc.wantErr)):
				t.Fatalf("want an error on %s, got %v", tc.wantErr, errs)
			}
		})
	}
}

// TestStorageCodecRoundTrip: the storage codec writes coordination.k8s.io/v1
// and reads it back into the same Go type through the internal version.
func TestStorageCodecRoundTrip(t *testing.T) {
	s := runtime.NewScheme()
	if err := AddToScheme(s); err != nil {
		t.Fatal(err)
	}
	codecs := serializer.NewCodecFactory(s)
	codec := codecs.LegacyCodec(coordinationv1.SchemeGroupVersion)
	data, err := runtime.Encode(codec, valid())
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), `"apiVersion":"coordination.k8s.io/v1"`) {
		t.Fatalf("stored as %s", data)
	}
	into := &coordinationv1.Lease{}
	if _, _, err := codec.Decode(data, nil, into); err != nil {
		t.Fatal(err)
	}
	if *into.Spec.HolderIdentity != "broker-1" {
		t.Fatalf("decoded %+v", into)
	}
	if _, err := s.ConvertToVersion(valid(), schema.GroupVersion{Group: coordinationv1.GroupName, Version: runtime.APIVersionInternal}); err != nil {
		t.Fatalf("to the hub: %v", err)
	}
	out := &coordinationv1.Lease{}
	if err := s.Convert(valid(), out, nil); err != nil {
		t.Fatalf("Convert: %v", err)
	}
}

func TestAttrs(t *testing.T) {
	l := valid()
	l.Labels = map[string]string{"a": "b"}
	labels, fields, err := getAttrs(l)
	if err != nil || labels["a"] != "b" || fields["metadata.name"] != l.Name || fields["metadata.namespace"] != l.Namespace {
		t.Fatalf("labels %v fields %v err %v", labels, fields, err)
	}
}
