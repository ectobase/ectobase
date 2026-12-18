// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package volumescheduler implements the volume scheduler, which places
// Volumes on VolumePools.
package volumescheduler

import (
	"fmt"
	"slices"

	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
)

// Request is what one Volume needs from a VolumePool.
type Request struct {
	// Class is the Volume's VolumeClass, which the pool must serve.
	Class string
	// Selector must match the pool's labels.
	Selector labels.Selector
	// Bytes is the Volume's size.
	Bytes int64
	// Capabilities are the VolumePool capabilities the Volume needs: oci-disk
	// for a Volume imported from an OCI disk artifact.
	Capabilities []string
}

// BuildRequest derives the placement request for vol.
func BuildRequest(vol *storagev1alpha1.Volume) (Request, error) {
	req := Request{Class: vol.Spec.VolumeClassRef.Name, Selector: labels.Everything(), Bytes: vol.Spec.Size.Value()}
	if vol.Spec.VolumePoolSelector != nil {
		sel, err := metav1.LabelSelectorAsSelector(vol.Spec.VolumePoolSelector)
		if err != nil {
			return Request{}, fmt.Errorf("invalid volume pool selector: %w", err)
		}
		req.Selector = sel
	}
	if vol.Spec.Source != nil {
		req.Capabilities = []string{storagev1alpha1.VolumePoolCapabilityOCIDisk}
	}
	return req, nil
}

// Counts reports whether vol counts against the capacity of the pool it is
// placed on: it is placed and has not failed. A Failed Volume stays on its
// pool, which does not account for it either.
func Counts(vol *storagev1alpha1.Volume) bool {
	return vol.Status.VolumePoolRef != nil && vol.Status.Phase != storagev1alpha1.VolumePhaseFailed
}

// PlacedBytes sums, per pool, the sizes of the Volumes central has placed
// there that count against it (see Counts).
func PlacedBytes(vols []storagev1alpha1.Volume) map[string]int64 {
	placed := map[string]int64{}
	for i := range vols {
		if v := &vols[i]; Counts(v) {
			placed[v.Status.VolumePoolRef.Name] += v.Spec.Size.Value()
		}
	}
	return placed
}

// Available returns how many bytes pool can still take, given that central
// has placed `placed` bytes there (cache plus assumed placements): the
// pool's available bytes, minus the placements it has not accounted for yet.
// This is the machine scheduler's formula, in bytes.
func Available(pool *storagev1alpha1.VolumePool, placed int64) int64 {
	c := pool.Status.Capacity
	return c.Available.Value() - max(0, placed-c.Allocated.Value())
}

// Candidate is a pool that fits a request, and its available bytes.
type Candidate struct {
	Pool      string
	Available int64
}

// Rejections counts why pools did not fit.
type Rejections struct {
	NotReady, Class, Capability, Selector, Full int
}

func (r Rejections) String() string {
	return fmt.Sprintf("no volume pool fits: %d not Ready, %d do not offer the class, %d lack a capability the volume needs, %d excluded by the volume pool selector, %d without room",
		r.NotReady, r.Class, r.Capability, r.Selector, r.Full)
}

// Feasible returns the pools that can take req: Ready for their current
// generation, serving its class, with every capability it needs, matching
// its selector, and with at least req.Bytes available. placed maps a pool
// name to the bytes central has placed there.
func Feasible(req Request, pools []storagev1alpha1.VolumePool, placed map[string]int64) ([]Candidate, Rejections) {
	var (
		candidates []Candidate
		rejections Rejections
	)
	for i := range pools {
		pool := &pools[i]
		switch {
		case !ready(pool):
			rejections.NotReady++
		case !offers(pool, req.Class):
			rejections.Class++
		case !capable(pool, req.Capabilities):
			rejections.Capability++
		case !req.Selector.Matches(labels.Set(pool.Labels)):
			rejections.Selector++
		default:
			if available := Available(pool, placed[pool.Name]); available >= req.Bytes {
				candidates = append(candidates, Candidate{Pool: pool.Name, Available: available})
			} else {
				rejections.Full++
			}
		}
	}
	return candidates, rejections
}

func offers(pool *storagev1alpha1.VolumePool, class string) bool {
	return slices.ContainsFunc(pool.Status.Classes, func(c storagev1alpha1.VolumePoolClassStatus) bool {
		return c.Name == class
	})
}

// capable reports whether pool has every capability in needs.
func capable(pool *storagev1alpha1.VolumePool, needs []string) bool {
	for _, c := range needs {
		if !slices.Contains(pool.Status.Capabilities, c) {
			return false
		}
	}
	return true
}

// Choose picks the candidate with the least available bytes, which bin-packs
// volumes and keeps large holes open for large volumes; ties go to the
// lexically smallest pool name.
func Choose(candidates []Candidate) (Candidate, bool) {
	if len(candidates) == 0 {
		return Candidate{}, false
	}
	best := candidates[0]
	for _, c := range candidates[1:] {
		if c.Available < best.Available || (c.Available == best.Available && c.Pool < best.Pool) {
			best = c
		}
	}
	return best, true
}

// ready reports whether pool is Ready for its current generation. A Ready
// its volumeprovider reported for an earlier generation is not trusted yet.
func ready(pool *storagev1alpha1.VolumePool) bool {
	c := meta.FindStatusCondition(pool.Status.Conditions, storagev1alpha1.ConditionReady)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == pool.Generation
}
