// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hostscheduler

import (
	"context"
	"errors"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
)

// snapshotAttempts bounds how often one sweep takes its snapshot.
const snapshotAttempts = 5

// snapshotPage is how many objects one LIST page of a snapshot holds.
const snapshotPage = 500

// snapshotPages bounds the pages of one LIST: a server that keeps
// answering with a continue token ends the attempt (far above any cell:
// 10000 pages of 500 objects).
const snapshotPages = 10000

// Snapshot is the cell's allocation state at one etcd revision (cell
// allocation and fencing design §4.11): the instance copies, the records,
// the Hosts and the network grant copies, every list at Revision.
type Snapshot struct {
	Revision  string
	Instances []runtimev1alpha1.MachineInstance
	Records   []runtimev1alpha1.HostAllocation
	Hosts     []runtimev1alpha1.Host
	Grants    []runtimev1alpha1.NetworkAttachment
}

// lister lists, uncached: a client.Reader's List.
type lister interface {
	List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error
}

// errMixed: a LIST of a snapshot was answered at another revision than the
// snapshot's.
var errMixed = errors.New("a snapshot LIST was answered at another revision")

// takeSnapshot takes a Snapshot through c, an uncached reader (C7): a quorum
// LIST of the instances, whose collection's resourceVersion is the
// snapshot's revision R, then LISTs of the records, Hosts and grant copies
// at exactly R (resourceVersion=R, resourceVersionMatch=Exact). Every page
// of every LIST must be answered at R: a collection at another revision,
// a 410 (R compacted), or any error discards the whole snapshot, which is
// taken again, at most snapshotAttempts times; retried is called for each
// retake. A snapshot is never returned mixed.
func takeSnapshot(ctx context.Context, c lister, retried func()) (*Snapshot, error) {
	var last error
	for attempt := range snapshotAttempts {
		if attempt > 0 {
			retried()
		}
		s, err := snapshotOnce(ctx, c)
		if err == nil {
			return s, nil
		}
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		last = err
	}
	return nil, fmt.Errorf("no consistent snapshot in %d attempts: %w", snapshotAttempts, last)
}

func snapshotOnce(ctx context.Context, c lister) (*Snapshot, error) {
	s := &Snapshot{}
	instances := &runtimev1alpha1.MachineInstanceList{}
	if err := listAt(ctx, c, instances, &s.Revision, func() { s.Instances = append(s.Instances, instances.Items...) }); err != nil {
		return nil, fmt.Errorf("listing the instances: %w", err)
	}
	records := &runtimev1alpha1.HostAllocationList{}
	if err := listAt(ctx, c, records, &s.Revision, func() { s.Records = append(s.Records, records.Items...) }); err != nil {
		return nil, fmt.Errorf("listing the records at %s: %w", s.Revision, err)
	}
	hosts := &runtimev1alpha1.HostList{}
	if err := listAt(ctx, c, hosts, &s.Revision, func() { s.Hosts = append(s.Hosts, hosts.Items...) }); err != nil {
		return nil, fmt.Errorf("listing the Hosts at %s: %w", s.Revision, err)
	}
	grants := &runtimev1alpha1.NetworkAttachmentList{}
	if err := listAt(ctx, c, grants, &s.Revision, func() { s.Grants = append(s.Grants, grants.Items...) }); err != nil {
		return nil, fmt.Errorf("listing the grant copies at %s: %w", s.Revision, err)
	}
	return s, nil
}

// listAt lists every page of list at revision *rev (a quorum LIST, which
// sets *rev, when it is empty), calling took after each page. A page
// answered at another revision is errMixed.
func listAt(ctx context.Context, c lister, list client.ObjectList, rev *string, took func()) error {
	cont := ""
	for range snapshotPages {
		// A decode keeps what its response omits (an absent continue
		// token, absent items): every page starts from an empty list.
		list.SetContinue("")
		if err := meta.SetList(list, []runtime.Object{}); err != nil {
			return err
		}
		opts := []client.ListOption{client.Limit(snapshotPage)}
		if cont != "" {
			// A continue token carries its list's revision.
			opts = append(opts, client.Continue(cont))
		} else if *rev != "" {
			opts = append(opts, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: *rev, ResourceVersionMatch: metav1.ResourceVersionMatchExact}})
		}
		if err := c.List(ctx, list, opts...); err != nil {
			if apierrors.IsResourceExpired(err) || apierrors.IsGone(err) {
				return fmt.Errorf("revision %s is compacted: %w", *rev, err)
			}
			return err
		}
		got := list.GetResourceVersion()
		switch {
		case *rev == "":
			*rev = got
		case got != *rev:
			return fmt.Errorf("%w: %s, not %s", errMixed, got, *rev)
		}
		took()
		cont = list.GetContinue()
		if cont == "" {
			return nil
		}
	}
	return fmt.Errorf("the LIST did not end within %d pages", snapshotPages)
}
