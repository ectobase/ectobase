// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package cellconn_test

import (
	"context"
	"errors"
	"fmt"
	"net/netip"
	"slices"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/cellconn"
	"github.com/ectobase/ectobase/pkg/providercell"
)

// reached records the requests that get to the backend.
type reached struct {
	grpc.ClientConnInterface
	got []proto.Message
}

func (r *reached) Invoke(_ context.Context, _ string, args, _ any, _ ...grpc.CallOption) error {
	r.got = append(r.got, args.(proto.Message))
	return nil
}

var cellA = providercell.Cell{Name: "a", UID: "cell-a", HostRanges: []netip.Prefix{netip.MustParsePrefix("10.1.0.0/24")}}

func yes() bool { return true }

// calls are the methods a cell may call, by service.
var calls = map[string][]string{
	volumeruntimev1alpha1.VolumeRuntime_ServiceDesc.ServiceName:   {"AssessHosts", "AuthorizeHost", "Fence", "Publish", "Unpublish"},
	networkruntimev1alpha1.NetworkRuntime_ServiceDesc.ServiceName: {"AssessHosts", "Commit", "Fence", "Unfence", "Withdraw"},
}

// each calls do for every method of both runtimes, with a request that names a
// host and a reason where it can, and nothing else.
func each(t *testing.T, do func(t *testing.T, service, method string, req proto.Message)) {
	t.Helper()
	for service := range calls {
		d, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(service))
		if err != nil {
			t.Fatal(err)
		}
		methods := d.(protoreflect.ServiceDescriptor).Methods()
		for i := range methods.Len() {
			m := methods.Get(i)
			typ, err := protoregistry.GlobalTypes.FindMessageByName(m.Input().FullName())
			if err != nil {
				t.Fatal(err)
			}
			t.Run(service+"/"+string(m.Name()), func(t *testing.T) {
				req := typ.New().Interface()
				if f := field(req, "host"); f != nil {
					req.ProtoReflect().Set(f, protoreflect.ValueOfMessage((&corev1alpha1.HostIncarnation{Name: "h", Uid: "h-uid"}).ProtoReflect()))
				}
				if f := field(req, "reason"); f != nil {
					req.ProtoReflect().Set(f, protoreflect.ValueOfString("HostLost"))
				}
				do(t, service, string(m.Name()), req)
			})
		}
	}
}

func field(req proto.Message, name protoreflect.Name) protoreflect.FieldDescriptor {
	return req.ProtoReflect().Descriptor().Fields().ByName(name)
}

// TestEveryCallOfACell goes over every method the runtimes have, one added
// later too: it reaches the backend as this cell's, or not at all.
func TestEveryCallOfACell(t *testing.T) {
	each(t, func(t *testing.T, service, method string, req proto.Message) {
		r := &reached{}
		conn := cellconn.Conn(cellA, r, yes)
		// What the caller claims is replaced.
		if f := field(req, "delegation"); f != nil && method != "Delegate" {
			req.ProtoReflect().Set(f, protoreflect.ValueOfMessage((&corev1alpha1.DelegationRef{AssignmentUid: "other", CellUid: "cell-b"}).ProtoReflect()))
		}
		if f := field(req, "cell_uid"); f != nil {
			req.ProtoReflect().Set(f, protoreflect.ValueOfString("cell-b"))
		}
		sent := proto.Clone(req)
		err := conn.Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, req, nil)
		if !slices.Contains(calls[service], method) {
			if !errors.Is(err, cellconn.ErrNotACells) || len(r.got) != 0 {
				t.Fatalf("not a cell's call: %v, reached %v", err, r.got)
			}
			return
		}
		if err != nil || len(r.got) != 1 {
			t.Fatalf("%v, reached %v", err, r.got)
		}
		if !proto.Equal(req, sent) {
			t.Error("the caller's request was changed")
		}
		got := r.got[0]
		if f := field(got, "cell_uid"); f != nil && got.ProtoReflect().Get(f).String() != "cell-a" {
			t.Errorf("cell_uid: %v", got)
		}
		if method == "AssessHosts" {
			if field(got, "cell_uid") == nil {
				t.Error("an assessment that names no cell")
			}
			return
		}
		want := &corev1alpha1.DelegationRef{AssignmentUid: "asg", CellUid: "cell-a"}
		if d := got.(interface {
			GetDelegation() *corev1alpha1.DelegationRef
		}).GetDelegation(); !proto.Equal(d, want) {
			t.Errorf("delegation %v, want %v", d, want)
		}

		// Without an assignment, or a cell, nothing is sent.
		r.got = nil
		nameless := cellA
		nameless.UID = ""
		for what, err := range map[string]error{
			"without an assignment": conn.Invoke(t.Context(), "/"+service+"/"+method, req, nil),
			"without a cell":        cellconn.Conn(nameless, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, req, nil),
		} {
			if !errors.Is(err, cellconn.ErrNotACells) || len(r.got) != 0 {
				t.Errorf("%s: %v, reached %v", what, err, r.got)
			}
		}
	})
}

// TestNoCallOfACellEndsADelegation: whichever request can.
func TestNoCallOfACellEndsADelegation(t *testing.T) {
	n := 0
	each(t, func(t *testing.T, service, method string, req proto.Message) {
		f := field(req, "ends_delegation")
		if f == nil {
			return
		}
		n++
		req.ProtoReflect().Set(f, protoreflect.ValueOfMessage((&corev1alpha1.EndedDelegation{AssignmentUid: "asg", UpToEpoch: 1005}).ProtoReflect()))
		r := &reached{}
		err := cellconn.Conn(cellA, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, req, nil)
		if !errors.Is(err, cellconn.ErrNotACells) || len(r.got) != 0 {
			t.Errorf("%v, reached %v", err, r.got)
		}
	})
	if n != 4 {
		t.Errorf("%d requests can end a delegation, want 4", n)
	}
}

// TestEveryAddressOfACell: every field with addresses, in a host too, is held
// against the cell's ranges.
func TestEveryAddressOfACell(t *testing.T) {
	n := 0
	each(t, func(t *testing.T, service, method string, req proto.Message) {
		if !slices.Contains(calls[service], method) {
			return
		}
		fields := req.ProtoReflect().Descriptor().Fields()
		for i := range fields.Len() {
			f := fields.Get(i)
			var with func(address string) proto.Message
			switch {
			case strings.Contains(string(f.Name()), "address"):
				with = func(address string) proto.Message {
					m := proto.Clone(req)
					m.ProtoReflect().Mutable(f).List().Append(protoreflect.ValueOfString(address))
					return m
				}
			case f.IsList() && f.Message() != nil && f.Message().Name() == "HostTarget":
				with = func(address string) proto.Message {
					m := proto.Clone(req)
					m.ProtoReflect().Mutable(f).List().Append(protoreflect.ValueOfMessage((&corev1alpha1.HostTarget{Addresses: []string{address}}).ProtoReflect()))
					return m
				}
			default:
				continue
			}
			n++
			for address, own := range map[string]bool{"10.1.0.9": true, "10.2.0.9": false, "nonsense": false} {
				r := &reached{}
				err := cellconn.Conn(cellA, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, with(address), nil)
				if own && (err != nil || len(r.got) != 1) || !own && (!errors.Is(err, cellconn.ErrAddress) || len(r.got) != 0) {
					t.Errorf("%s of %s: %v, reached %v", address, f.Name(), err, r.got)
				}
			}
		}
	})
	if n != 5 {
		t.Errorf("%d fields hold addresses, want 5", n)
	}
}

// TestAddressesOfOneHost: each field with addresses is limited per host, in an
// assessment of several hosts too.
func TestAddressesOfOneHost(t *testing.T) {
	addresses := func(n int) (out []string) {
		for i := range n {
			out = append(out, fmt.Sprintf("10.1.0.%d", i+1))
		}
		return out
	}
	n := 0
	each(t, func(t *testing.T, service, method string, req proto.Message) {
		if !slices.Contains(calls[service], method) {
			return
		}
		for count, ok := range map[int]bool{providercell.MaxHostAddresses: true, providercell.MaxHostAddresses + 1: false} {
			m := proto.Clone(req)
			switch r := m.(type) {
			case *volumeruntimev1alpha1.AssessHostsRequest:
				r.Hosts = []*corev1alpha1.HostTarget{{Addresses: addresses(16)}, {Addresses: addresses(count)}}
			case *networkruntimev1alpha1.AssessHostsRequest:
				r.Hosts = []*corev1alpha1.HostTarget{{Addresses: addresses(16)}, {Addresses: addresses(count)}}
			case *volumeruntimev1alpha1.AuthorizeHostRequest:
				r.Addresses = addresses(count)
			case *volumeruntimev1alpha1.FenceRequest:
				r.HostAddresses = addresses(count)
			case *networkruntimev1alpha1.FenceRequest:
				r.HostAddresses = addresses(count)
			default:
				return
			}
			n++
			r := &reached{}
			err := cellconn.Conn(cellA, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, m, nil)
			if ok && (err != nil || len(r.got) != 1) || !ok && (!errors.Is(err, cellconn.ErrAddress) || len(r.got) != 0) {
				t.Errorf("%d addresses: %v, reached %d", count, err, len(r.got))
			}
		}
	})
	if n != 2*5 {
		t.Errorf("%d calls with addresses, want 10", n)
	}
}

// TestHostOfACell: a call for a host names its incarnation.
func TestHostOfACell(t *testing.T) {
	n := 0
	each(t, func(t *testing.T, service, method string, req proto.Message) {
		f := field(req, "host")
		if f == nil || !slices.Contains(calls[service], method) {
			return
		}
		n++
		for _, h := range []*corev1alpha1.HostIncarnation{nil, {Name: "h"}, {Uid: "h-uid"}} {
			m := proto.Clone(req)
			m.ProtoReflect().Clear(f)
			if h != nil {
				m.ProtoReflect().Set(f, protoreflect.ValueOfMessage(h.ProtoReflect()))
			}
			r := &reached{}
			err := cellconn.Conn(cellA, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, m, nil)
			if !errors.Is(err, cellconn.ErrNotACells) || len(r.got) != 0 {
				t.Errorf("host %v: %v, reached %v", h, err, r.got)
			}
		}
	})
	if n != 2 {
		t.Errorf("%d calls name a host, want 2: AuthorizeHost and Commit", n)
	}
}

// TestReasonOfACellsFence: the API's reasons, and no text of the cell's own.
func TestReasonOfACellsFence(t *testing.T) {
	n := 0
	each(t, func(t *testing.T, service, method string, req proto.Message) {
		f := field(req, "reason")
		if f == nil {
			return
		}
		n++
		for reason, ok := range map[string]bool{"HostLost": true, "CellLost": true, "Manual": true,
			"Migration": false, "Terminated": false, "BindingChanged": false, "": false, "hostlost": false, "HostLost-1": false} {
			req.ProtoReflect().Set(f, protoreflect.ValueOfString(reason))
			r := &reached{}
			err := cellconn.Conn(cellA, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), "/"+service+"/"+method, req, nil)
			if ok && (err != nil || len(r.got) != 1) || !ok && (!errors.Is(err, cellconn.ErrNotACells) || len(r.got) != 0) {
				t.Errorf("reason %q: %v, reached %v", reason, err, r.got)
			}
		}
	})
	if n != 2 {
		t.Errorf("%d calls carry a reason, want 2", n)
	}
}

// TestExclusionOfACellsFence: whether a cell's lost host has to be excluded
// reaches the backend as the cell's Fence says it.
func TestExclusionOfACellsFence(t *testing.T) {
	for _, required := range []bool{true, false} {
		r := &reached{}
		req := &volumeruntimev1alpha1.FenceRequest{Reason: "HostLost", HostExclusionRequired: required}
		if err := cellconn.Conn(cellA, r, yes).Invoke(cellconn.WithAssignment(t.Context(), "asg"), volumeruntimev1alpha1.VolumeRuntime_Fence_FullMethodName, req, nil); err != nil {
			t.Fatal(err)
		}
		if len(r.got) != 1 || r.got[0].(*volumeruntimev1alpha1.FenceRequest).GetHostExclusionRequired() != required {
			t.Errorf("host_exclusion_required %v reached the backend as %v", required, r.got)
		}
	}
}

func TestConnWithoutDelegation(t *testing.T) {
	r := &reached{}
	conn := cellconn.Conn(cellA, r, func() bool { return false })
	_, err := volumeruntimev1alpha1.NewVolumeRuntimeClient(conn).Publish(cellconn.WithAssignment(t.Context(), "asg"), &volumeruntimev1alpha1.PublishRequest{})
	if !errors.Is(err, cellconn.ErrUnsupported) || len(r.got) != 0 {
		t.Errorf("a backend that does not advertise delegation: %v, reached %v", err, r.got)
	}
	if _, err := identityv1alpha1.NewIdentityClient(conn).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{}); err != nil || len(r.got) != 1 {
		t.Errorf("Identity: %v", err)
	}
	if _, err := conn.NewStream(t.Context(), nil, "/x/Y"); !errors.Is(err, cellconn.ErrNotACells) {
		t.Errorf("a stream: %v", err)
	}
}
