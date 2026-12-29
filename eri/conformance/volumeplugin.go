// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package conformance

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/ectobase/ectobase/eri/capability"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	volumepluginv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeplugin/v1alpha1"
	"github.com/ectobase/ectobase/eri/subject"
)

// VolumePluginFixture is how the VolumePlugin suite reaches a provider.
type VolumePluginFixture struct {
	// Dial connects to the VolumePlugin server on one host. Required.
	Dial Dialer
	// NewConnection returns a connection the host can stage for attachment
	// attachmentID of volume volumeID, as VolumeRuntime.Publish would return
	// it. It is called once per attachment. The suite chooses both ids and
	// VolumePlugin has no create verb, so NewConnection must lazily create
	// whatever backing storage the volume needs (and clean it up, e.g. with
	// t.Cleanup). Its credential must be secret material, not a value the
	// provider names anyway (such as the attachment or volume id): the
	// suite checks that no answer echoes it. Required.
	NewConnection func(t *testing.T, volumeID, attachmentID string) *corev1alpha1.VolumeConnection
	// BootID returns the id of the host's present boot, as the plugin reads it.
	// Default: the kernel's.
	BootID func(t *testing.T) string
	// Statements says how the plugin's release statements are verified. Unset,
	// the plugin is one whose backend needs none, and Unstage must answer none.
	Statements *StatementFixture
	// HoldStage keeps the next Stage of an attachment, before it takes effect, as a
	// plugin that queues its work may, also over a restart. arrived is closed once
	// it is kept, and release lets it go on. The row on it is skipped without it.
	HoldStage func(t *testing.T, attachmentID string) (arrived <-chan struct{}, release func())
	// LoseRecords restarts the plugin without its durable records, as if they were
	// deleted while the host runs, and returns once it answers again. back restarts it
	// with the same records. A plugin that keeps none has no such func: its row is skipped.
	LoseRecords func(t *testing.T) (back func())
	// Ephemeral is of a plugin that makes a disk for each attachment on the host. The
	// rows on such disks are skipped without it.
	Ephemeral *EphemeralFixture
	// CallTimeout is the deadline of each RPC. Default: DefaultCallTimeout.
	CallTimeout time.Duration
}

// kernelBootID is the id of the boot that the suite runs in.
func kernelBootID(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	expectOK(t, err, "reading the kernel's boot id (VolumePluginFixture.BootID is not set)")
	return strings.TrimSpace(string(b))
}

// VolumePlugin checks a VolumePlugin endpoint against ERI spec §3, as revised by
// §7. It is node tier: Stage acquires, Unstage cleans up, and there are no
// fence verbs.
func VolumePlugin(t *testing.T, f VolumePluginFixture) {
	required(t, "VolumePluginFixture", "Dial", f.Dial == nil)
	required(t, "VolumePluginFixture", "NewConnection", f.NewConnection == nil)
	tm := newTiming(f.CallTimeout, 0, 0, 0)
	sd := volumepluginv1alpha1.File_ectobase_eri_volumeplugin_v1alpha1_volumeplugin_proto.Services().ByName("VolumePlugin")
	identityRows(t, f.Dial, tm, string(sd.FullName()))

	client := func(t *testing.T) volumepluginv1alpha1.VolumePluginClient {
		return volumepluginv1alpha1.NewVolumePluginClient(connect(t, f.Dial, tm.call))
	}
	// volume is a subject with one connection per attachment, made on first use.
	type volume struct {
		id    string
		conns map[string]*corev1alpha1.VolumeConnection
	}
	newVolume := func(*testing.T) *volume {
		return &volume{id: unique("vol"), conns: map[string]*corev1alpha1.VolumeConnection{}}
	}
	// host is the plugin's, under one generation in each of its boots.
	bootID, of, taken := f.BootID, testIncarnation(), map[string]string{}
	if bootID == nil {
		bootID = kernelBootID
	}
	if f.Statements != nil {
		of = f.Statements.Host
	}
	host := func(t *testing.T) *corev1alpha1.HostIncarnation {
		t.Helper()
		boot := bootID(t)
		if taken[boot] == "" {
			taken[boot] = subject.NewGeneration(boot)
		}
		h := proto.CloneOf(of)
		h.Generation = taken[boot]
		return h
	}
	stageReq := func(t *testing.T, v *volume, id string, epoch int64, mode corev1alpha1.GrantMode) *volumepluginv1alpha1.StageRequest {
		conn, ok := v.conns[id]
		if !ok {
			conn = f.NewConnection(t, v.id, id)
			v.conns[id] = conn
		}
		return &volumepluginv1alpha1.StageRequest{AttachmentId: id, VolumeId: v.id, Epoch: epoch, Mode: mode, Connection: conn, Host: host(t)}
	}
	stage := func(t *testing.T, req *volumepluginv1alpha1.StageRequest) (*volumepluginv1alpha1.StageResponse, error) {
		t.Helper()
		c := client(t)
		cleanup(t, tm, func(ctx context.Context) error {
			_, err := c.Unstage(ctx, &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
			return err
		})
		resp, err := c.Stage(t.Context(), req)
		if err == nil && resp.GetDevice().GetKind() == nil {
			t.Fatalf("Stage returned no device (%v)", resp)
		}
		return resp, err
	}

	t.Run("Stage is idempotent", func(t *testing.T) {
		req := stageReq(t, newVolume(t), unique("att"), 1, active)
		first, err := stage(t, req)
		expectOK(t, err, "Stage")
		if first.GetDecrypted() {
			t.Fatal("Stage without an at-rest key must not report decrypted")
		}
		second, err := stage(t, req)
		expectOK(t, err, "repeated Stage")
		if !proto.Equal(first, second) {
			t.Fatalf("repeated Stage returned %v, want the first response %v", second, first)
		}
	})

	t.Run("Stage with the same id and different content is CONFLICT", func(t *testing.T) {
		req := stageReq(t, newVolume(t), unique("att"), 1, active)
		_, err := stage(t, req)
		expectOK(t, err, "Stage")
		changed := proto.CloneOf(req)
		changed.ReadOnly = !changed.ReadOnly
		_, err = stage(t, changed)
		expectReason(t, err, eristatus.ReasonConflict, "Stage with another read_only")
	})

	t.Run("no Stage answer echoes the connection's credential", func(t *testing.T) {
		v := newVolume(t)
		req := stageReq(t, v, unique("att"), 2, active)
		resp, err := stage(t, req)
		expectOK(t, err, "Stage")
		expectNoEcho(t, req, nil, "Stage", resp.GetDevice().GetBlockPath(), resp.GetDevice().GetVhostUserBlkSocket())

		changed := proto.CloneOf(req)
		changed.ReadOnly = !changed.ReadOnly
		_, err = stage(t, changed)
		expectReason(t, err, eristatus.ReasonConflict, "Stage with another read_only")
		expectNoEcho(t, changed, err, "Stage with another read_only")

		stale := stageReq(t, v, unique("att"), 1, active)
		_, err = stage(t, stale)
		expectReason(t, err, eristatus.ReasonStaleEpoch, "Stage below the active epoch")
		expectNoEcho(t, stale, err, "Stage below the active epoch")
	})

	info, err := identityv1alpha1.NewIdentityClient(connect(t, f.Dial, tm.call)).GetInfo(t.Context(), &identityv1alpha1.GetInfoRequest{})
	expectOK(t, err, "GetInfo")
	if capability.SafeRetries(info.GetCapabilities(), capability.SafeRetryStage) {
		// identity.proto, eri.ectobase.dev/safe-retry: the attachment id is
		// the identity, and an unstaged one is never staged again.
		t.Run("safe retry: a delayed Stage after a successful Unstage is refused, and the attachment stays unstaged", func(t *testing.T) {
			req := stageReq(t, newVolume(t), unique("att"), 1, active)
			_, err := stage(t, req)
			expectOK(t, err, "Stage")
			_, err = stage(t, req)
			expectOK(t, err, "the repeated Stage (one staging)")
			_, err = client(t).Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
			expectOK(t, err, "Unstage")
			if _, err := stage(t, req); err == nil {
				t.Fatal("the delayed Stage of the unstaged attachment succeeded: it must never be staged again")
			}
		})
		t.Run("safe retry: a Stage that arrives only after its Unstage, on a volume never staged, is refused", func(t *testing.T) {
			// Stronger than ERI spec §7.9, which records nothing for an
			// unknown subject: the original may be the volume's first.
			req := stageReq(t, newVolume(t), unique("att"), 1, active)
			_, err := client(t).Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
			expectOK(t, err, "Unstage before any Stage")
			if _, err := stage(t, req); err == nil {
				t.Fatal("the Stage that the Unstage overtook succeeded: it must never be staged")
			}
		})
	}

	stated := stagedRows{f: f.Statements, client: client, hold: f.HoldStage, bootID: bootID,
		newStage: func(t *testing.T) *volumepluginv1alpha1.StageRequest {
			return stageReq(t, newVolume(t), unique("att"), 3, active)
		},
		stage: func(t *testing.T, req *volumepluginv1alpha1.StageRequest) error { _, err := stage(t, req); return err },
	}
	stated.rows(t)

	if f.Ephemeral != nil {
		ephemeralRows(t, ephemeral[*volume]{f: f.Ephemeral, newVolume: newVolume,
			stage: func(t *testing.T, v *volume, id string, epoch int64) (*corev1alpha1.VolumeDevice, error) {
				resp, err := stage(t, stageReq(t, v, id, epoch, active))
				return resp.GetDevice(), err
			},
			unstage: func(t *testing.T, v *volume, id string, epoch int64) error {
				_, err := client(t).Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: id, VolumeId: v.id, Epoch: epoch})
				return err
			}})
	}

	restart := func(*testing.T) {}
	if f.Statements != nil && f.Statements.Restart != nil {
		restart = f.Statements.Restart
	}
	t.Run("Unstage is OK again, with the same outcome, and for an attachment that never was", func(t *testing.T) {
		for _, req := range []*volumepluginv1alpha1.StageRequest{stated.staged(t), stated.newStage(t)} {
			var first corev1alpha1.ReleaseOutcome
			for i := range 3 {
				if i == 2 {
					restart(t)
				}
				if f.Statements == nil {
					_, err := stated.unstage(t, req, 7)
					expectOK(t, err, "Unstage")
					continue
				}
				switch got := stated.said(t, req, "repeated").GetOutcome(); {
				case i == 0:
					first = got
				case got != first:
					t.Fatalf("a repeated Unstage says %v, the first said %v", got, first)
				}
			}
		}
	})

	t.Run("calls for different attachments come at the same time, and each is answered as if it were alone", func(t *testing.T) {
		const disks = 8
		c := client(t)
		var reqs []*volumepluginv1alpha1.StageRequest
		for i := range disks {
			req := stageReq(t, newVolume(t), unique("att"), 1, []corev1alpha1.GrantMode{active, target}[i%2])
			cleanup(t, tm, func(ctx context.Context) error {
				_, err := c.Unstage(ctx, &volumepluginv1alpha1.UnstageRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
				return err
			})
			reqs = append(reqs, req)
		}
		together := func(what string, call func(i int) error) {
			t.Helper()
			var wg sync.WaitGroup
			errs := make([]error, disks)
			for i := range disks {
				wg.Go(func() { errs[i] = call(i) })
			}
			wg.Wait()
			for _, err := range errs {
				expectOK(t, err, what+", with others at the same time")
			}
		}

		staged, paths := make([]*volumepluginv1alpha1.StageResponse, disks), map[string]bool{}
		together("Stage", func(i int) (err error) { staged[i], err = c.Stage(t.Context(), reqs[i]); return err })
		for i, req := range reqs {
			again, err := c.Stage(t.Context(), req)
			expectOK(t, err, "repeated Stage")
			if staged[i].GetDevice().GetKind() == nil || !proto.Equal(staged[i], again) {
				t.Fatalf("attachment %d of %d got another device than when it is asked for alone", i, disks)
			}
			if path := staged[i].GetDevice().GetBlockPath(); path != "" && paths[path] {
				t.Fatalf("two attachments got the device %s", path)
			} else {
				paths[path] = true
			}
		}
		together("Promote or a repeated Stage", func(i int) error {
			if req := reqs[i]; req.GetMode() == target {
				_, err := c.Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch(), Host: req.GetHost()})
				return err
			}
			_, err := c.Stage(t.Context(), reqs[i])
			return err
		})
		const revision = 7
		said := make([]*corev1alpha1.SignedStatement, disks)
		together("Unstage", func(i int) error {
			resp, err := c.Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: reqs[i].GetAttachmentId(), VolumeId: reqs[i].GetVolumeId(), Epoch: reqs[i].GetEpoch(),
				BindingRevision: revision, Host: reqs[i].GetHost()})
			said[i] = resp.GetStatement()
			return err
		})
		for i, req := range reqs {
			if f.Statements == nil {
				break
			}
			if st := stated.verified(t, req, revision, said[i], "with others at the same time"); st.GetOutcome() != flushed {
				t.Fatalf("the statement of an Unstage with others at the same time says %v, want %v", st.GetOutcome(), flushed)
			}
		}
	})

	for _, mode := range []corev1alpha1.GrantMode{active, target} {
		t.Run(fmt.Sprintf("what ended here stays over once a later epoch is staged, %v", mode), func(t *testing.T) {
			v := newVolume(t)
			old := stageReq(t, v, unique("att"), 1, active)
			_, err := stage(t, old)
			expectOK(t, err, "Stage")
			ended := []*volumepluginv1alpha1.StageRequest{old, stageReq(t, v, unique("att"), 2, active)}
			for _, req := range ended {
				_, err := stated.unstage(t, req, 7)
				expectOK(t, err, "Unstage")
			}
			later := stageReq(t, v, unique("att"), 3, mode)
			_, err = stage(t, later)
			expectOK(t, err, "Stage of a later epoch")
			for range 2 {
				for _, req := range ended {
					if _, err := stage(t, req); err == nil {
						t.Fatalf("an attachment that ended at epoch %d was staged again", req.GetEpoch())
					}
				}
				if f.Statements == nil {
					_, err := stated.unstage(t, old, 7)
					expectOK(t, err, "Unstage, once a later epoch is staged")
				} else if st := stated.said(t, old, "once a later epoch is staged"); st.GetOutcome() != flushed && (st.GetOutcome() != unsure || st.GetUnsureReason() != noReason || st.GetSettled()) {
					t.Fatalf("of an attachment that was staged and flushed the plugin says %v, %v, settled %v; want FLUSHED as before, or UNSURE without a reason and not settled", st.GetOutcome(), st.GetUnsureReason(), st.GetSettled())
				}
				restart(t)
			}
			_, err = stage(t, later)
			expectOK(t, err, "the later Stage, repeated")
		})
	}

	t.Run("without its records the plugin serves nothing", func(t *testing.T) {
		staged := stated.staged(t)
		withoutRecords(t, f.LoseRecords, restart, f.Dial, tm, func() {
			for _, req := range []*volumepluginv1alpha1.StageRequest{staged, stated.newStage(t)} {
				_, err := client(t).Stage(t.Context(), req)
				expectNoRecords(t, err, "Stage")
				_, err = client(t).Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: req.GetAttachmentId(), VolumeId: req.GetVolumeId(), Epoch: req.GetEpoch()})
				expectNoRecords(t, err, "Promote")
				if _, err := stated.unstage(t, req, 7); err != nil || f.Statements == nil {
					expectNoRecords(t, err, "Unstage")
					continue
				}
				if st := stated.said(t, req, "without records"); st.GetOutcome() != unsure || st.GetUnsureReason() != noReason {
					t.Fatalf("without its records the plugin says %v, %v; want UNSURE without a reason", st.GetOutcome(), st.GetUnsureReason())
				}
			}
		})
		expectOK(t, stated.stage(t, stated.newStage(t)), "Stage once the records are back")
	})

	t.Run("in a new boot the plugin begins with empty records by itself, also if it had lost them", func(t *testing.T) {
		if f.LoseRecords == nil || f.Statements == nil || f.Statements.Reboot == nil {
			t.Skip("VolumePluginFixture.LoseRecords or StatementFixture.Reboot is not set")
		}
		earlier := stated.staged(t)
		back := f.LoseRecords(t)
		rebooted := false
		defer func() {
			if !rebooted {
				back() // Records of the boot before are none of the next one's.
			}
		}()
		f.Statements.Reboot(t)
		rebooted = true
		if !isReady(t, f.Dial, tm) {
			t.Fatal("the plugin is not ready in a new boot")
		}
		stated.because(t, earlier, generationOver, "of the boot before")
		stated.says(t, stated.staged(t), flushed, "of the new boot")
	})

	grantRows(t, grants[*volume]{
		tier:        nodeTier,
		acquireVerb: "Stage",
		releaseVerb: "Unstage",
		newSubject:  newVolume,
		acquire: func(t *testing.T, v *volume, id string, epoch int64, mode corev1alpha1.GrantMode) error {
			_, err := stage(t, stageReq(t, v, id, epoch, mode))
			return err
		},
		release: func(t *testing.T, v *volume, id string, epoch int64) error {
			_, err := client(t).Unstage(t.Context(), &volumepluginv1alpha1.UnstageRequest{AttachmentId: id, VolumeId: v.id, Epoch: epoch})
			return err
		},
		promote: func(t *testing.T, v *volume, id string, epoch int64) error {
			_, err := client(t).Promote(t.Context(), &volumepluginv1alpha1.PromoteRequest{AttachmentId: id, VolumeId: v.id, Epoch: epoch})
			return err
		},
	})

	noFenceVerbs(t, f.Dial, tm, sd)
}
