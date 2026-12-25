// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package subject

import (
	"crypto/rand"
	"regexp"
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

// ValidateGeneration checks host as a backend that keeps the generation with the binding
// takes it (core.HostIncarnation): InvalidArgument without a name, a UID or a generation,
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
