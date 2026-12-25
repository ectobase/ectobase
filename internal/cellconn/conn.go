// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package cellconn is what pkg/volumeprovider and pkg/networkprovider share to
// serve cells (M5 contracts, sections 5 to 8): the connection every backend
// call for a cell goes through (Conn), what the backend's refusals mean, and
// how one process keeps independent connections to central and its cells.
package cellconn

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/types"

	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/pkg/providercell"
)

var (
	// ErrUnsupported: the backend does not advertise delegation. An older one
	// would not see the delegation of a call, and take it for central's.
	ErrUnsupported = errors.New("the provider's backend does not advertise delegation (eri.ectobase.dev/delegation)")
	// ErrAddress: a call names an address that is not one of the cell's hosts.
	ErrAddress = errors.New("refused a host address")
	// ErrNotACells: a call a cell never makes, or one without what every call
	// of a cell has.
	ErrNotACells = errors.New("no call of a cell")
)

// fenceReasons are those a Fence has in the API, and ReasonHandover. A backend may keep
// the reason with each obligation, so free text of a cell would grow its record.
var fenceReasons = []runtimev1alpha1.FenceReason{
	runtimev1alpha1.FenceReasonHostLost, runtimev1alpha1.FenceReasonCellLost, runtimev1alpha1.FenceReasonManual,
	runtimev1alpha1.FenceReasonReleaseUnsure, ReasonHandover,
}

// ReasonHandover is the reason of the Fence by which a VolumeProvider ends the source
// of a live migration that has arrived. No Fence of the API has it.
const ReasonHandover = "LiveHandover"

type assignmentKey struct{}

// WithAssignment returns ctx for the backend calls on an object whose
// spec.assignmentRef.uid is uid.
func WithAssignment(ctx context.Context, uid types.UID) context.Context {
	return context.WithValue(ctx, assignmentKey{}, uid)
}

// Conn returns backend as cell sees it. It is the one place that decides what a
// call made for a cell may say: the libraries' cell side holds no other
// connection to the backend.
//   - The call is one of those a cell makes: Publish, AuthorizeHost, Commit,
//     Promote, Unpublish, Withdraw, Fence, AssessHosts and Identity's. Any
//     other, a new one too, is refused: never Delegate.
//   - Every one of them that changes something carries the delegation:
//     assignment_uid from the context (WithAssignment), cell_uid from cell,
//     which is the process's configuration. Without either it is refused.
//   - It ends no delegation (ends_delegation).
//   - Every host address in it is in cell's ranges, and no host has more than
//     providercell.MaxHostAddresses.
//   - AuthorizeHost, a volume's Promote and Commit name the host incarnation,
//     with its UID: the backend cannot judge a binding without it.
//   - A Fence's reason is one the API has, or ReasonHandover.
//   - The backend advertises delegation (delegates).
//
// A refused call does not reach the backend.
func Conn(cell providercell.Cell, backend grpc.ClientConnInterface, delegates func() bool) grpc.ClientConnInterface {
	return &conn{cell: cell, backend: backend, delegates: delegates}
}

type conn struct {
	cell      providercell.Cell
	backend   grpc.ClientConnInterface
	delegates func() bool
}

var identityPrefix = "/" + identityv1alpha1.Identity_ServiceDesc.ServiceName + "/"

func (c *conn) Invoke(ctx context.Context, method string, args, reply any, opts ...grpc.CallOption) error {
	if strings.HasPrefix(method, identityPrefix) {
		return c.backend.Invoke(ctx, method, args, reply, opts...)
	}
	req, err := c.asCell(ctx, method, args)
	if err != nil {
		return err
	}
	return c.backend.Invoke(ctx, method, req, reply, opts...)
}

// NewStream is refused: no call of a cell is a stream.
func (c *conn) NewStream(_ context.Context, _ *grpc.StreamDesc, method string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
	return nil, fmt.Errorf("%w: %s", ErrNotACells, method)
}

// asCell is args as the cell's call.
func (c *conn) asCell(ctx context.Context, method string, args any) (proto.Message, error) {
	msg, ok := args.(proto.Message)
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrNotACells, method)
	}
	if !c.delegates() {
		return nil, ErrUnsupported
	}
	msg = proto.Clone(msg)
	cellUID := string(c.cell.UID)
	var (
		addresses []string
		ends      *corev1alpha1.EndedDelegation
		// to is the request's delegation.
		to **corev1alpha1.DelegationRef
		// wrong is what the request lacks, whoever sends it.
		wrong string
	)
	switch r := msg.(type) {
	case *volumeruntimev1alpha1.AssessHostsRequest:
		r.CellUid = cellUID
		return msg, c.checkHosts(r.GetHosts())
	case *networkruntimev1alpha1.AssessHostsRequest:
		r.CellUid = cellUID
		return msg, c.checkHosts(r.GetHosts())
	case *volumeruntimev1alpha1.PublishRequest:
		to = &r.Delegation
	case *volumeruntimev1alpha1.AuthorizeHostRequest:
		to, addresses, r.CellUid, wrong = &r.Delegation, r.GetAddresses(), cellUID, wrongHost(r.GetHost())
	case *volumeruntimev1alpha1.PromoteRequest:
		to, wrong = &r.Delegation, wrongHost(r.GetHost())
	case *volumeruntimev1alpha1.UnpublishRequest:
		to, ends = &r.Delegation, r.GetEndsDelegation()
	case *volumeruntimev1alpha1.FenceRequest:
		to, ends, addresses, wrong = &r.Delegation, r.GetEndsDelegation(), r.GetHostAddresses(), wrongReason(r.GetReason())
	case *networkruntimev1alpha1.CommitRequest:
		to, wrong = &r.Delegation, wrongHost(r.GetHost())
	case *networkruntimev1alpha1.PromoteRequest:
		to = &r.Delegation
	case *networkruntimev1alpha1.WithdrawRequest:
		to, ends = &r.Delegation, r.GetEndsDelegation()
	case *networkruntimev1alpha1.FenceRequest:
		to, ends, wrong = &r.Delegation, r.GetEndsDelegation(), wrongReason(r.GetReason())
	default:
		return nil, fmt.Errorf("%w: %s", ErrNotACells, method)
	}
	if ends != nil {
		return nil, fmt.Errorf("%w: %s ends a delegation, which central alone does", ErrNotACells, method)
	}
	if wrong != "" {
		return nil, fmt.Errorf("%w: %s %s", ErrNotACells, method, wrong)
	}
	assignment, _ := ctx.Value(assignmentKey{}).(types.UID)
	if assignment == "" || cellUID == "" {
		return nil, fmt.Errorf("%w: %s without an assignment or a cell", ErrNotACells, method)
	}
	*to = &corev1alpha1.DelegationRef{AssignmentUid: string(assignment), CellUid: cellUID}
	return msg, c.check(addresses)
}

func wrongHost(h *corev1alpha1.HostIncarnation) string {
	if h.GetName() == "" || h.GetUid() == "" {
		return "without the name and the UID of its host"
	}
	return ""
}

func wrongReason(reason string) string {
	if !slices.Contains(fenceReasons, runtimev1alpha1.FenceReason(reason)) {
		return fmt.Sprintf("for the unknown reason %.40q", reason)
	}
	return ""
}

func (c *conn) checkHosts(hosts []*corev1alpha1.HostTarget) error {
	for _, h := range hosts {
		if err := c.check(h.GetAddresses()); err != nil {
			return fmt.Errorf("host %s: %w", h.GetHost().GetName(), err)
		}
	}
	return nil
}

func (c *conn) check(addresses []string) error {
	if err := c.cell.CheckAddresses(addresses); err != nil {
		return fmt.Errorf("%w: %w", ErrAddress, err)
	}
	return nil
}
