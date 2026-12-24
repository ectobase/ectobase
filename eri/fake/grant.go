// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fake

import (
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// provider is the name every fake reports through Identity.
const provider = "fake.ectobase.dev"

// contractVersion is the ERI contract version every fake implements.
const contractVersion = "v1alpha1"

// errNoRecords is what a plugin without its records answers (LoseRecords).
var errNoRecords = status.Error(codes.FailedPrecondition, "the plugin has no records of this host")

// grantMode maps a wire GrantMode to a subject.Mode.
func grantMode(m corev1alpha1.GrantMode) (subject.Mode, error) {
	switch m {
	case corev1alpha1.GrantMode_GRANT_MODE_ACTIVE:
		return subject.Active, nil
	case corev1alpha1.GrantMode_GRANT_MODE_MIGRATION_TARGET:
		return subject.MigrationTarget, nil
	default:
		return 0, status.Errorf(codes.InvalidArgument, "grant mode %v is not allowed", m)
	}
}

// sameGrant reports whether two acquire requests of one holder are equal
// apart from their grant mode and their host. The tracker has already
// checked the mode: a promoted holder is re-acquired in either mode (ERI
// spec §7.4). The host is the caller's incarnation, no content of the
// attachment: host scope is the Authority's to decide.
func sameGrant(a, b proto.Message) bool {
	a, b = proto.Clone(a), proto.Clone(b)
	for _, m := range []proto.Message{a, b} {
		r := m.ProtoReflect()
		for _, name := range []protoreflect.Name{"mode", "host"} {
			if fd := r.Descriptor().Fields().ByName(name); fd != nil {
				r.Clear(fd)
			}
		}
	}
	return proto.Equal(a, b)
}

// released remembers a released holder: its subject and epoch, so that a
// repeated Promote of it is still checked against what it held (ERI spec
// §7.4: Promote is a no-op after the promoted holder is released).
type released struct {
	subject string
	epoch   int64
}

// holderOf returns the subject and epoch holder id held, from its live
// record or its release, or NotFound for an id never seen.
func holderOf(id string, live func(string) (string, int64, bool), gone map[string]released) (string, int64, error) {
	if subj, epoch, ok := live(id); ok {
		return subj, epoch, nil
	}
	if r, ok := gone[id]; ok {
		return r.subject, r.epoch, nil
	}
	return "", 0, status.Errorf(codes.NotFound, "holder %s not found", id)
}
