// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"strconv"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// fakeLister serves each list kind's items in pages of two, at revision rev
// unless answer says otherwise for a call (its index among all calls).
type fakeLister struct {
	rev    int
	calls  int
	answer func(call int, kind string, opts *client.ListOptions) (rev string, err error)
}

func (f *fakeLister) List(_ context.Context, list client.ObjectList, opts ...client.ListOption) error {
	o := &client.ListOptions{}
	o.ApplyOptions(opts)
	call := f.calls
	f.calls++
	kind := ""
	rev := strconv.Itoa(f.rev)
	page := func(n int) {}
	switch l := list.(type) {
	case *runtimev1alpha1.MachineInstanceList:
		kind = "instances"
		page = func(n int) {
			for i := range n {
				l.Items = append(l.Items, runtimev1alpha1.MachineInstance{ObjectMeta: metav1.ObjectMeta{Name: "i" + strconv.Itoa(i)}})
			}
		}
	case *runtimev1alpha1.HostAllocationList:
		kind = "records"
		page = func(n int) {
			for i := range n {
				l.Items = append(l.Items, runtimev1alpha1.HostAllocation{ObjectMeta: metav1.ObjectMeta{Name: "h" + strconv.Itoa(i)}})
			}
		}
	case *runtimev1alpha1.HostList:
		kind = "hosts"
	case *runtimev1alpha1.NetworkAttachmentList:
		kind = "grants"
	}
	if f.answer != nil {
		r, err := f.answer(call, kind, o)
		if err != nil {
			return err
		}
		if r != "" {
			rev = r
		}
	}
	if o.Raw != nil && o.Raw.ResourceVersion != "" && o.Raw.ResourceVersionMatch != metav1.ResourceVersionMatchExact {
		return errors.New("a snapshot list at a revision is Exact")
	}
	// Two pages: the first continues.
	page(2)
	list.SetResourceVersion(rev)
	if o.Continue == "" {
		list.SetContinue("more")
	}
	return nil
}

// TestSnapshot: the sweep's snapshot (design §4.11, C7): every list, and
// every page of it, is at the revision R of the first; a list answered at
// another revision, a 410, or an error discards the whole snapshot, which is
// taken again a bounded number of times. It never returns a mixed one.
func TestSnapshot(t *testing.T) {
	gone := apierrors.NewResourceExpired("too old resource version")
	for _, tc := range []struct {
		name    string
		answer  func(call int, kind string, opts *client.ListOptions) (string, error)
		retries int
		fails   bool
	}{
		{"every list at R", nil, 0, false},
		{"a later list answered at a newer revision, once", func(call int, kind string, _ *client.ListOptions) (string, error) {
			if call == 2 && kind == "records" {
				return "8", nil
			}
			return "", nil
		}, 1, false},
		{"a continued page at another revision, once", func(call int, kind string, o *client.ListOptions) (string, error) {
			if call == 1 && o.Continue != "" {
				return "6", nil
			}
			return "", nil
		}, 1, false},
		{"a compaction past R: 410, once", func(call int, kind string, _ *client.ListOptions) (string, error) {
			if call == 3 {
				return "", gone
			}
			return "", nil
		}, 1, false},
		{"always mixed: the snapshot fails, and nothing is returned", func(call int, kind string, _ *client.ListOptions) (string, error) {
			if kind == "hosts" {
				return "9", nil
			}
			return "", nil
		}, snapshotAttempts - 1, true},
		{"an error that is no 410", func(call int, kind string, _ *client.ListOptions) (string, error) {
			if kind == "grants" {
				return "", apierrors.NewServiceUnavailable("etcd")
			}
			return "", nil
		}, snapshotAttempts - 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeLister{rev: 7, answer: tc.answer}
			retries := 0
			s, err := takeSnapshot(context.Background(), f, func() { retries++ })
			if tc.fails {
				if err == nil || s != nil {
					t.Fatalf("snapshot %+v, %v: a mixed snapshot is never returned", s, err)
				}
			} else {
				if err != nil {
					t.Fatal(err)
				}
				if s.Revision != "7" || len(s.Instances) != 4 || len(s.Records) != 4 {
					t.Fatalf("snapshot at %s, %d instances, %d records", s.Revision, len(s.Instances), len(s.Records))
				}
			}
			if retries != tc.retries {
				t.Fatalf("%d retries, want %d", retries, tc.retries)
			}
		})
	}
}
