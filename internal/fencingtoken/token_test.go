// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package fencingtoken

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	coordinationv1 "k8s.io/api/coordination/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/utils/ptr"
)

func TestStringAndParse(t *testing.T) {
	tok := Token{LeaseUID: "u-1", Transitions: 3, Holder: "pod-1_0f6c;x"}
	if got := tok.String(); got != "v1;u-1;3;pod-1_0f6c;x" {
		t.Fatalf("String() = %q", got)
	}
	back, err := Parse(tok.String())
	if err != nil || back != tok {
		t.Fatalf("Parse(String()) = %+v, %v", back, err)
	}
	for _, bad := range []string{
		"", "v1", "v1;u;3", "v2;u;3;h", "v1;;3;h", "v1;u;;h", "v1;u;-1;h", "v1;u;+1;h", "v1;u;01;h",
		"v1;u;3;", "v1;u;99999999999;h", "v1;u;x;h", "v1;u u;3;h",
	} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q) accepted", bad)
		}
	}
}

// lease is a role's election Lease as stored: uid u-1, held by pod-1 since
// transition 3, renewed at renew for 15 s.
func lease(renew time.Time) *coordinationv1.Lease {
	return &coordinationv1.Lease{
		ObjectMeta: metav1.ObjectMeta{Name: "ectobase-cell-scheduler.ectobase.dev", UID: "u-1"},
		Spec: coordinationv1.LeaseSpec{HolderIdentity: ptr.To("pod-1"), LeaseTransitions: ptr.To[int32](3),
			LeaseDurationSeconds: ptr.To[int32](15), RenewTime: ptr.To(metav1.NewMicroTime(renew))},
	}
}

func TestCheck(t *testing.T) {
	now := time.Unix(1000, 0)
	current := Token{LeaseUID: "u-1", Transitions: 3, Holder: "pod-1"}
	for _, tc := range []struct {
		name  string
		tok   Token
		lease *coordinationv1.Lease
		ok    bool
	}{
		{"the current token", current, lease(now.Add(-14 * time.Second)), true},
		{"a stale holder", Token{LeaseUID: "u-1", Transitions: 3, Holder: "pod-0"}, lease(now), false},
		{"the same holder, older transitions", Token{LeaseUID: "u-1", Transitions: 2, Holder: "pod-1"}, lease(now), false},
		{"the same holder, newer transitions", Token{LeaseUID: "u-1", Transitions: 4, Holder: "pod-1"}, lease(now), false},
		{"a recreated Lease (new UID)", Token{LeaseUID: "u-0", Transitions: 3, Holder: "pod-1"}, lease(now), false},
		{"an expired Lease", current, lease(now.Add(-15 * time.Second)), false},
		{"no Lease", current, nil, false},
		{"a released Lease", current, func() *coordinationv1.Lease { l := lease(now); l.Spec.HolderIdentity = nil; return l }(), false},
		{"no renewTime", current, func() *coordinationv1.Lease { l := lease(now); l.Spec.RenewTime = nil; return l }(), false},
		{"no duration", current, func() *coordinationv1.Lease { l := lease(now); l.Spec.LeaseDurationSeconds = nil; return l }(), false},
		{"no transitions recorded", Token{LeaseUID: "u-1", Holder: "pod-1"},
			func() *coordinationv1.Lease { l := lease(now); l.Spec.LeaseTransitions = nil; return l }(), true},
	} {
		err := Check(tc.tok, tc.lease, now)
		if (err == nil) != tc.ok {
			t.Errorf("%s: %v", tc.name, err)
		}
		switch {
		case err == nil:
		case tc.name == "an expired Lease":
			// The holder may renew yet: the client retries, its tenure goes on.
			if !errors.Is(err, ErrExpired) || errors.Is(err, ErrStale) || !strings.Contains(err.Error(), "the election Lease expired") {
				t.Errorf("%s: %v, want ErrExpired", tc.name, err)
			}
		case !errors.Is(err, ErrStale) || !strings.Contains(err.Error(), "stale fencing token"):
			t.Errorf("%s: the refusal does not name the stale token: %v", tc.name, err)
		}
	}
}

func TestPresented(t *testing.T) {
	ctx := context.Background()
	if _, err := Presented(ctx); !errors.Is(err, ErrMissing) {
		t.Errorf("no header: %v", err)
	}
	if _, err := Presented(WithPresented(ctx, nil)); !errors.Is(err, ErrMissing) {
		t.Errorf("an empty header: %v", err)
	}
	tok := Token{LeaseUID: "u-1", Transitions: 3, Holder: "pod-1"}
	if got, err := Presented(WithPresented(ctx, []string{tok.String()})); err != nil || got != tok {
		t.Errorf("one header: %+v %v", got, err)
	}
	for _, values := range [][]string{{"v1;u-1;3"}, {tok.String(), tok.String()}} {
		if _, err := Presented(WithPresented(ctx, values)); err == nil || errors.Is(err, ErrMissing) ||
			!strings.Contains(err.Error(), "malformed fencing token") {
			t.Errorf("%q: %v", values, err)
		}
	}
}

func TestTransport(t *testing.T) {
	var sent []string
	next := roundTripper(func(r *http.Request) (*http.Response, error) {
		sent = append(sent, r.Method+" "+r.URL.Path+" "+strings.Join(r.Header.Values(Header), ","))
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(""))}, nil
	})
	tok := Token{LeaseUID: "u-1", Transitions: 3, Holder: "pod-1"}
	current := ErrNoTenure
	var ends []error
	rt := Transport(func() (Token, error) { return tok, current }, func(err error) { ends = append(ends, err) })(next)
	do := func(method, path string) error {
		r, _ := http.NewRequest(method, "https://cell"+path, nil)
		r.Header.Set(Header, "forged")
		resp, err := rt.RoundTrip(r)
		if err == nil {
			_ = resp.Body.Close()
		}
		return err
	}
	inst := "/apis/runtime.ectobase.dev/v1alpha1/namespaces/t/machineinstances/a"
	lease := "/apis/coordination.k8s.io/v1/namespaces/ectobase-election/leases/x"
	// Another coordination.k8s.io resource is no Lease: it is not exempt.
	candidate := "/apis/coordination.k8s.io/v1alpha2/namespaces/ectobase-election/leasecandidates/x"

	// Without a tenure: reads and Lease writes go; every other write is
	// refused here, unsent.
	if err := do(http.MethodGet, inst); err != nil {
		t.Errorf("a read without a tenure: %v", err)
	}
	if err := do(http.MethodPut, lease); err != nil {
		t.Errorf("a Lease write without a tenure: %v", err)
	}
	if err := do(http.MethodPost, "/apis/coordination.k8s.io/v1/namespaces/ectobase-election/leases"); err != nil {
		t.Errorf("a Lease create without a tenure: %v", err)
	}
	for _, m := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		if err := do(m, inst); !errors.Is(err, ErrNoTenure) {
			t.Errorf("%s without a tenure: %v", m, err)
		}
	}
	if len(sent) != 3 || strings.Contains(strings.Join(sent, " "), "forged") {
		t.Fatalf("sent %q", sent)
	}

	// With one: every write carries it, reads and Lease writes do not.
	sent, current = nil, nil
	for _, m := range []string{http.MethodGet, http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete} {
		if err := do(m, inst); err != nil {
			t.Errorf("%s: %v", m, err)
		}
	}
	if err := do(http.MethodPatch, lease); err != nil {
		t.Errorf("a Lease write: %v", err)
	}
	if err := do(http.MethodPatch, candidate); err != nil {
		t.Errorf("a LeaseCandidate write: %v", err)
	}
	want := []string{"GET " + inst + " ", "POST " + inst + " " + tok.String(), "PUT " + inst + " " + tok.String(),
		"PATCH " + inst + " " + tok.String(), "DELETE " + inst + " " + tok.String(), "PATCH " + lease + " ", "PATCH " + candidate + " " + tok.String()}
	if strings.Join(sent, "\n") != strings.Join(want, "\n") {
		t.Errorf("sent\n%s\nwant\n%s", strings.Join(sent, "\n"), strings.Join(want, "\n"))
	}

	// A tenure that ended refuses as none.
	ended := errors.New("the tenure ended")
	current = ended
	if err := do(http.MethodPatch, inst); !errors.Is(err, ended) {
		t.Errorf("after the tenure: %v", err)
	}
}

type roundTripper func(*http.Request) (*http.Response, error)

func (f roundTripper) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// TestTransportEndsTheTenureOnAStaleRefusal: a write the cell refuses for a
// stale token ends the process's tenure (a leader whose clock runs slow
// would otherwise be refused forever while client-go renews on); a
// refusal for another reason, a retryable answer, or a success do not.
func TestTransportEndsTheTenureOnAStaleRefusal(t *testing.T) {
	tok := Token{LeaseUID: "u-1", Transitions: 3, Holder: "pod-1"}
	gr := schema.GroupResource{Group: "runtime.ectobase.dev", Resource: "machineinstances"}
	for _, tc := range []struct {
		name string
		err  *apierrors.StatusError // the server's answer; nil is a 200
		ends bool
	}{
		{"a success", nil, false},
		{"a stale token", Refusal(gr, "a", fmt.Errorf("%w: the election Lease is held by %q since transition %d", ErrStale, "pod-2", 4)), true},
		{"a missing token", Refusal(gr, "a", ErrMissing), false},
		{"a malformed token", Refusal(gr, "a", errors.New("malformed fencing token")), false},
		{"another refusal", apierrors.NewForbidden(gr, "a", errors.New("the cell scheduler writes no such thing")), false},
		{"an expired Lease", Retry(fmt.Errorf("%w at 12:00", ErrExpired)), false},
		{"an unreadable Lease", Retry(errors.New("the cell could not read the election Lease: retry later")), false},
	} {
		next := roundTripper(func(*http.Request) (*http.Response, error) {
			if tc.err == nil {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("{}"))}, nil
			}
			body, _ := json.Marshal(tc.err.Status())
			return &http.Response{StatusCode: int(tc.err.Status().Code), Body: io.NopCloser(bytes.NewReader(body))}, nil
		})
		var ends []error
		rt := Transport(func() (Token, error) { return tok, nil }, func(err error) { ends = append(ends, err) })(next)
		r, _ := http.NewRequest(http.MethodPatch, "https://cell/apis/runtime.ectobase.dev/v1alpha1/namespaces/t/machineinstances/a", nil)
		resp, err := rt.RoundTrip(r)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		// The answer reaches the caller whole.
		got, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if tc.err != nil {
			want, _ := json.Marshal(tc.err.Status())
			if !bytes.Equal(got, want) {
				t.Errorf("%s: the body was not passed on: %s", tc.name, got)
			}
		}
		if (len(ends) == 1) != tc.ends || len(ends) > 1 {
			t.Errorf("%s: ended %v, want ended=%v", tc.name, ends, tc.ends)
		}
	}
}
