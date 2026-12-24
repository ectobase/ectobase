// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
)

// reliesRows are G29, one row for each call that lets somebody else have a volume, or
// forgets a binding, because the generation of its host has ended. The end alone cuts
// off nobody, so each of them has to do that for its volume before it is OK.
func (g *volumeGenerations) reliesRows(t *testing.T, s generationSuite, held func(*testing.T, Dialer, *corev1alpha1.HostIncarnation) (*generationVolume, boundTo),
	connect func(*testing.T, *generationVolume, boundTo) string) {
	type old struct {
		*generationVolume
		b boundTo                  // the holder whose generation has ended
		d *corev1alpha1.Delegation // of the volume, or to give it
	}
	released := func(why corev1alpha1.UnsureReason) func(*testing.T, old) error {
		return func(t *testing.T, o old) error {
			_, err := o.unpublish(t, o.b, o.says(t, o.b, why, false))
			return err
		}
	}
	reboundBy := func(why corev1alpha1.UnsureReason) func(*testing.T, old) error {
		return func(t *testing.T, o old) error {
			req := rebound(o.bindings[attachmentOf(o.prefix, o.b)])
			req.Statements = o.says(t, o.b, why, false)
			_, err := g.client(t, o.dial).AuthorizeHost(t.Context(), req)
			return err
		}
	}
	after := func(mode corev1alpha1.GrantMode) boundTo {
		return boundTo{epoch: 2, mode: mode, host: testIncarnation()}
	}
	for name, path := range map[string]struct {
		before func(t *testing.T, o old) func(t *testing.T) error // nil: relies is all
		relies func(t *testing.T, o old) error
		cell   bool // the holder is a cell's
	}{
		"Fence that names nobody":                           {relies: func(t *testing.T, o old) error { return o.fence(t, lostFence{upTo: o.b.epoch}) }},
		"Unpublish with GENERATION_OVER":                    {relies: released(generationOver)},
		"Unpublish with CUT_OFF":                            {relies: released(cutOff)},
		"AuthorizeHost of a newer binding, GENERATION_OVER": {relies: reboundBy(generationOver)},
		"AuthorizeHost of a newer binding, CUT_OFF":         {relies: reboundBy(cutOff)},
		"Publish and AuthorizeHost of the next holder":      {relies: func(t *testing.T, o old) error { return o.take(t, after(active)) }},
		"Delegate": {relies: func(t *testing.T, o old) error { return delegateTo(t, g, o.generationVolume, o.d) }},
		"the next holder of a cell": {relies: func(t *testing.T, o old) error {
			return o.take(t, boundTo{epoch: o.b.epoch + 1, host: testIncarnation(), of: o.d})
		}, cell: true},
		"Unpublish of the base grant, which ends a cell's range": {relies: func(t *testing.T, o old) error {
			_, err := g.client(t, o.dial).Unpublish(t.Context(), &volumeruntimev1alpha1.UnpublishRequest{
				AttachmentId: o.d.GetBaseAttachmentId(), VolumeId: o.id, Epoch: o.d.GetBaseEpoch(), EndsDelegation: ended(o.d)})
			return err
		}, cell: true},
		"Promote of a migration target": {before: func(t *testing.T, o old) func(*testing.T) error {
			to := after(target)
			expectOK(t, o.take(t, to), "a migration target beside the holder")
			return func(t *testing.T) error {
				_, err := g.client(t, o.dial).Promote(t.Context(), promoteBound(o.bindings[attachmentOf(o.prefix, to)]))
				return err
			}
		}},
	} {
		t.Run("G29: the end of a generation is relied on only once the volume's clients are out: "+name, func(t *testing.T) {
			for _, step := range []EndingStep{0, BeforeBlock, BeforeReadBack} {
				x := testIncarnation()
				o := old{d: newDelegation(delegatedBase, delegatedEnd)}
				if !path.cell {
					o.generationVolume, o.b = held(t, g.f.Dial, x)
				} else {
					o.generationVolume, o.b = g.newVolume(t, g.f.Dial), boundTo{epoch: delegatedBase + 1, host: x, of: o.d}
					if err := delegateTo(t, g, o.generationVolume, o.d); status.Code(err) == codes.Unimplemented {
						t.Skip("the backend takes no delegation")
					} else {
						expectOK(t, err, "Delegate")
					}
					expectOK(t, o.take(t, o.b), "a cell's attachment")
				}
				client := ""
				if g.f.Release.Connect != nil && s.f.Writes != nil {
					client = connect(t, o.generationVolume, o.b)
				}
				relies := func(t *testing.T) error { return path.relies(t, o) }
				if path.before != nil {
					relies = path.before(t, o)
				}
				s.lose(t, x) // by the Fence of another volume
				if step != 0 {
					if s.f.StopEnding == nil {
						return
					}
					works := s.f.StopEnding(t, step)
					if works == nil {
						continue
					}
					t.Cleanup(works) // more than once is fine
					for range 2 {
						if err := relies(t); err == nil {
							t.Fatal("OK before the clients of the ended generation were seen to be out")
						} else if status.Code(err) == codes.Unimplemented {
							t.Skip("the backend does not take the call")
						}
						s.restart(t)
					}
					works()
				}
				err := relies(t)
				if status.Code(err) == codes.Unimplemented {
					t.Skip("the backend does not take the call")
				}
				expectOK(t, err, name)
				if s.f.Blocked != nil && !s.f.Blocked(t, x.GetGeneration(), attachmentOf(o.prefix, o.b)) {
					t.Fatal("the backend does not block the old attachment")
				}
				if client != "" && s.f.Writes(t, client) {
					t.Fatalf("client %s of the ended generation still writes", client)
				}
			}
		})
	}
}

func delegateTo(t *testing.T, g *volumeGenerations, v *generationVolume, d *corev1alpha1.Delegation) error {
	t.Helper()
	_, err := g.client(t, v.dial).Delegate(t.Context(), &volumeruntimev1alpha1.DelegateRequest{VolumeId: v.id, Delegation: d})
	return err
}
