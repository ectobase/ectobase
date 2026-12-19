// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

// Package fencingtoken is the cell's leadership fencing token (cell
// allocation and fencing design §3): the tenure of an elected cell scheduler
// or cell controller manager, {election Lease UID, holderIdentity,
// leaseTransitions}. The process captures it once, when it wins the election
// (election.Tenure), and sends it on every non-exempt write in the
// Ectobase-Fencing-Token header (Transport); the cell-apiserver carries the
// header into the request context (WithPresented) and its admission checks
// it against a quorum read of the role's election Lease (Check).
//
// The check is made at admission time only: a write admitted while its
// tenure was current may still commit after the tenure ended (the gap
// between admission and the etcd transaction is unbounded). Capacity does
// not rest on the token. And expiry compares the server's clock with the
// holder's renewTime, so a holder whose clock runs fast extends the
// apparent validity of its Lease by its skew.
package fencingtoken

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
)

// Header is the request header that carries the token.
const Header = "Ectobase-Fencing-Token"

// version is the wire format's version, its first field.
const version = "v1"

// Token is a leadership tenure: the election Lease's metadata.uid, its
// spec.holderIdentity and its spec.leaseTransitions while the process held
// it.
type Token struct {
	LeaseUID    types.UID
	Transitions int32
	Holder      string
}

// String is the wire format, v1;<leaseUID>;<transitions>;<holder>: the
// holder last, the only field that may contain any character.
func (t Token) String() string {
	return fmt.Sprintf("%s;%s;%d;%s", version, t.LeaseUID, t.Transitions, t.Holder)
}

// Parse reads the wire format.
func Parse(s string) (Token, error) {
	parts := strings.SplitN(s, ";", 4)
	if len(parts) != 4 || parts[0] != version {
		return Token{}, fmt.Errorf("malformed fencing token %q: want %s;<leaseUID>;<transitions>;<holder>", s, version)
	}
	uid, transitions, holder := parts[1], parts[2], parts[3]
	n, err := strconv.ParseInt(transitions, 10, 32)
	switch {
	case uid == "" || strings.ContainsAny(uid, " \t"):
		return Token{}, fmt.Errorf("malformed fencing token %q: no Lease UID", s)
	case err != nil || n < 0 || strconv.FormatInt(n, 10) != transitions:
		return Token{}, fmt.Errorf("malformed fencing token %q: transitions are not a non-negative integer", s)
	case holder == "":
		return Token{}, fmt.Errorf("malformed fencing token %q: no holder", s)
	}
	return Token{LeaseUID: types.UID(uid), Transitions: int32(n), Holder: holder}, nil
}

// Of is the tenure the Lease l records, as stored.
func Of(l *coordinationv1.Lease) Token {
	t := Token{LeaseUID: l.UID}
	if l.Spec.HolderIdentity != nil {
		t.Holder = *l.Spec.HolderIdentity
	}
	if l.Spec.LeaseTransitions != nil {
		t.Transitions = *l.Spec.LeaseTransitions
	}
	return t
}

// ErrStale is a token whose tenure is over: the role's election Lease is
// gone, recreated, or records another holder or other transitions. The
// tenure never comes back: a process refused for it ends its tenure.
var ErrStale = errors.New("stale fencing token")

// ErrExpired is a token whose tenure the election Lease still records, but
// whose renewal has expired by the server's clock: the holder may renew
// yet (its clock may run slow), so the write is to be retried, not given
// up on.
var ErrExpired = errors.New("the election Lease expired")

// Check admits t iff the role's election Lease l, read from etcd at the
// server's time now, still records t's tenure (same UID, holder and
// transitions; else ErrStale) and has not expired by the server's clock
// (now before renewTime + leaseDurationSeconds, no skew allowance; else
// ErrExpired). l is nil if there is none.
func Check(t Token, l *coordinationv1.Lease, now time.Time) error {
	if l == nil {
		return fmt.Errorf("%w: the election Lease does not exist", ErrStale)
	}
	cur := Of(l)
	switch {
	case cur.LeaseUID != t.LeaseUID:
		return fmt.Errorf("%w: the election Lease was recreated (uid %s, the token's %s)", ErrStale, cur.LeaseUID, t.LeaseUID)
	case cur.Holder != t.Holder || cur.Transitions != t.Transitions:
		return fmt.Errorf("%w: the election Lease is held by %q since transition %d", ErrStale, cur.Holder, cur.Transitions)
	case l.Spec.RenewTime == nil || l.Spec.LeaseDurationSeconds == nil:
		return fmt.Errorf("%w: the election Lease records no renewal", ErrStale)
	}
	expiry := l.Spec.RenewTime.Add(time.Duration(*l.Spec.LeaseDurationSeconds) * time.Second)
	if !now.Before(expiry) {
		return fmt.Errorf("fencing token not current: %w at %s: retry once it is renewed", ErrExpired, expiry.UTC().Format(time.RFC3339Nano))
	}
	return nil
}

// The cause types of a fencing refusal (Refusal): every refusal carries
// CauseRefused, one of a stale token also CauseStale.
const (
	CauseRefused metav1.CauseType = "ectobase.dev/FencingTokenRefused"
	CauseStale   metav1.CauseType = "ectobase.dev/StaleFencingToken"
)

// Refusal is the cell's answer to a write whose token it refuses for err
// (missing, malformed, or ErrStale): 403 Forbidden, recognizable as a
// fencing refusal by its causes (IsRefusal, IsStale), so a client tells it
// from a refusal of what it writes.
func Refusal(gr schema.GroupResource, name string, err error) *apierrors.StatusError {
	s := apierrors.NewForbidden(gr, name, err)
	if s.ErrStatus.Details == nil {
		s.ErrStatus.Details = &metav1.StatusDetails{}
	}
	s.ErrStatus.Details.Causes = append(s.ErrStatus.Details.Causes, metav1.StatusCause{Type: CauseRefused, Message: err.Error()})
	if errors.Is(err, ErrStale) {
		s.ErrStatus.Details.Causes = append(s.ErrStatus.Details.Causes, metav1.StatusCause{Type: CauseStale, Message: err.Error()})
	}
	return s
}

// Retry is the cell's answer to a write whose token it cannot decide on
// now, for err: an expired Lease (ErrExpired) is 429 Too Many Requests, an
// election Lease the cell could not read 503 Service Unavailable, each
// with Retry-After, which client-go retries on.
func Retry(err error) *apierrors.StatusError {
	if errors.Is(err, ErrExpired) {
		return apierrors.NewTooManyRequests(err.Error(), 1)
	}
	s := apierrors.NewServiceUnavailable(err.Error())
	s.ErrStatus.Details = &metav1.StatusDetails{RetryAfterSeconds: 1}
	return s
}

// IsRefusal reports whether err is a fencing refusal (Refusal).
func IsRefusal(err error) bool { return hasCause(err, CauseRefused) }

// IsStale reports whether err refuses a stale token (Refusal of ErrStale).
func IsStale(err error) bool { return hasCause(err, CauseStale) }

func hasCause(err error, t metav1.CauseType) bool {
	var s apierrors.APIStatus
	if !errors.As(err, &s) {
		return false
	}
	return statusHasCause(s.Status(), t)
}

func statusHasCause(s metav1.Status, t metav1.CauseType) bool {
	if s.Code != http.StatusForbidden || s.Details == nil {
		return false
	}
	for _, c := range s.Details.Causes {
		if c.Type == t {
			return true
		}
	}
	return false
}

// ErrMissing is a write of a fenced identity that presents no token.
var ErrMissing = errors.New("missing fencing token: an elected cell process's write must carry its " + Header + " header")

type presentedKey struct{}

// WithPresented returns ctx carrying the values of the request's Header,
// for the admission of a controller identity's write.
func WithPresented(ctx context.Context, values []string) context.Context {
	return context.WithValue(ctx, presentedKey{}, values)
}

// Presented is the token a request presented (WithPresented): ErrMissing
// if none, an error if it is malformed or presented more than once.
func Presented(ctx context.Context) (Token, error) {
	values, _ := ctx.Value(presentedKey{}).([]string)
	switch len(values) {
	case 0:
		return Token{}, ErrMissing
	case 1:
		return Parse(values[0])
	}
	return Token{}, fmt.Errorf("malformed fencing token: %d %s headers", len(values), Header)
}

// ErrNoTenure refuses a write of a process that holds no tenure yet.
var ErrNoTenure = errors.New("no leadership tenure: the write is not sent")

// Transport returns a transport wrapper (rest.Config.Wrap) that sends
// current's token on every write, and refuses a write, unsent, when current
// returns an error (fail closed: no tenure yet, or the tenure ended). Reads
// and writes of Leases are exempt (design §3.3: the election Lease
// establishes the tenure, the progress Lease is a liveness signal): they go
// without a token. A header the caller set is never sent. A write the cell
// refuses for a stale token (IsStale) ends the tenure: stale is called with
// the refusal, so a leader whose clock runs slow, refused while client-go
// renews on, stops instead of being refused forever. A refusal for another
// reason, or a retryable answer, does not.
func Transport(current func() (Token, error), stale func(error)) func(http.RoundTripper) http.RoundTripper {
	return func(next http.RoundTripper) http.RoundTripper {
		return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
			if exempt(r) {
				if r.Header.Get(Header) == "" {
					return next.RoundTrip(r)
				}
				out := r.Clone(r.Context())
				out.Header.Del(Header)
				return next.RoundTrip(out)
			}
			t, err := current()
			if err != nil {
				closeBody(r)
				return nil, fmt.Errorf("%s %s: %w", r.Method, r.URL.Path, err)
			}
			out := r.Clone(r.Context())
			out.Header.Set(Header, t.String())
			resp, err := next.RoundTrip(out)
			if err == nil && resp.StatusCode == http.StatusForbidden && stale != nil {
				if s, ok := refusedStale(resp); ok {
					stale(fmt.Errorf("%s %s: %w", r.Method, r.URL.Path, apierrors.FromObject(&s)))
				}
			}
			return resp, err
		})
	}
}

// refusedStale reads a 403's body, leaving it for the caller as it was, and
// returns its Status if it refuses a stale token.
func refusedStale(resp *http.Response) (metav1.Status, bool) {
	if resp.Body == nil {
		return metav1.Status{}, false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	resp.Body = io.NopCloser(bytes.NewReader(body))
	if err != nil {
		return metav1.Status{}, false
	}
	var s metav1.Status
	if json.Unmarshal(body, &s) != nil || !statusHasCause(s, CauseStale) {
		return metav1.Status{}, false
	}
	return s, true
}

// exempt: a read, or a write of a Lease (coordination.k8s.io leases, and
// nothing else of that group).
func exempt(r *http.Request) bool {
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodOptions:
		return true
	}
	p := r.URL.Path
	return strings.HasPrefix(p, "/apis/coordination.k8s.io/") && (strings.Contains(p, "/leases/") || strings.HasSuffix(p, "/leases"))
}

// closeBody closes a request's body that RoundTrip does not send, as a
// RoundTripper must.
func closeBody(r *http.Request) {
	if r.Body != nil {
		_ = r.Body.Close()
	}
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
