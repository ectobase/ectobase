// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject

import (
	"crypto/rand"
	"regexp"
	"slices"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
)

// labelValue is a Kubernetes label value that is not empty.
var labelValue = regexp.MustCompile(`^[A-Za-z0-9]([-A-Za-z0-9_.]{0,61}[A-Za-z0-9])?$`)

// NewGeneration returns a new name for a stretch of a host's work in boot bootID.
func NewGeneration(bootID string) string {
	return bootID + "." + strings.ToLower(rand.Text()[:12])
}

// OfBoot reports whether generation was taken in boot bootID. A name without a boot
// id is of no boot that anybody knows.
func OfBoot(generation, bootID string) bool {
	i := strings.LastIndexByte(generation, '.')
	return i > 0 && i < len(generation)-1 && generation[:i] == bootID
}

// ValidateGeneration checks host as a backend that ends host generations takes it
// (core.HostIncarnation): InvalidArgument without a name, a UID or a generation,
// or with a generation that is no label value.
func ValidateGeneration(host *corev1alpha1.HostIncarnation) error {
	if host.GetName() == "" || host.GetUid() == "" {
		return status.Error(codes.InvalidArgument, "the request names no host incarnation: a name and a UID")
	}
	if !labelValue.MatchString(host.GetGeneration()) {
		return status.Errorf(codes.InvalidArgument, "the generation %q of host %s is not a label value of 1 to 63 characters", host.GetGeneration(), host.GetName())
	}
	return nil
}

// LostFence is a Fence that says which hosts are lost, of either runtime.
type LostFence interface {
	FenceRequest
	GetLostHosts() []*corev1alpha1.HostIncarnation
	GetCellLost() bool
}

// ValidateLost checks the hosts a Fence calls lost, for a backend that ends host
// generations: InvalidArgument if one is not a full incarnation with a
// generation, or if a cell says that a cell is lost.
func ValidateLost(req LostFence) error {
	if req.GetCellLost() && req.GetDelegation() != nil {
		return status.Error(codes.InvalidArgument, "only central calls a cell lost: delegation and cell_lost are both set")
	}
	for _, h := range req.GetLostHosts() {
		if err := ValidateGeneration(h); err != nil {
			return err
		}
	}
	return nil
}

// Lost reports whether req calls the host of a binding lost in its generation: cell
// and host are what the backend has on record of it. The host under another
// generation is not lost: it may be back, and req not know of it. cell is empty if
// the backend does not know it.
func Lost(req LostFence, cell string, host *corev1alpha1.HostIncarnation) bool {
	return req.GetCellLost() || Named(req, cell, host)
}

// Named reports whether the lost hosts of req name the host of a binding in its
// generation, as Lost does without cell_lost. Such a generation is ended also if
// the binding was cut off before: that the attachment's own clients are out does
// not say so of the host.
func Named(req LostFence, cell string, host *corev1alpha1.HostIncarnation) bool {
	return names(req, cell, host, true)
}

// Renamed reports whether the lost hosts of req name the host of a binding, but
// only in other generations than the binding's.
func Renamed(req LostFence, cell string, host *corev1alpha1.HostIncarnation) bool {
	return !Named(req, cell, host) && names(req, cell, host, false)
}

func names(req LostFence, cell string, host *corev1alpha1.HostIncarnation, exactly bool) bool {
	if ref := req.GetDelegation(); ref != nil && cell != "" && cell != ref.GetCellUid() {
		return false
	}
	return slices.ContainsFunc(req.GetLostHosts(), func(h *corev1alpha1.HostIncarnation) bool {
		return h.GetUid() == host.GetUid() && (!exactly || h.GetGeneration() == host.GetGeneration())
	})
}
