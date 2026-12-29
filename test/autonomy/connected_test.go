// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package autonomy_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	"github.com/ectobase/ectobase/eri/eristatus"
	corev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/core/v1alpha1"
	networkruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/networkruntime/v1alpha1"
	volumeruntimev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/volumeruntime/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/lifecycle"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// The epochs of a new delegated Machine: central gives it assigned, its cell
// uses those up to lastLocal, and nextAssigned is central's next one.
const (
	assigned     = int64(1)
	lastLocal    = assigned + runtimev1alpha1.DelegatedEpochs
	nextAssigned = lastLocal + 1
)

var _ = Describe("a delegated Machine while central is connected", func() {
	// replaced checks that central ended the first assignment with one Fence (recover) and
	// that the Machine runs under the next one, and returns where.
	replaced := func(ctx context.Context, m *machine) *placement {
		GinkgoHelper()
		p := m.runsAt(ctx, nextAssigned+1)
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m.Machine), got)).To(Succeed())
			g.Expect(got.Status.Epoch).To(Equal(nextAssigned))
			g.Expect(got.Status.Host).To(Equal(p.name))
			fences := m.fencesMade()
			g.Expect(fences).To(HaveLen(1))
			g.Expect(fences[0].Spec.Epoch).To(Equal(assigned))
			g.Expect(fences[0].Spec.DelegatedUpToEpoch).To(Equal(lastLocal))
			g.Expect(fences[0].Spec.Reason).To(Equal(runtimev1alpha1.FenceReasonManual))
		}).Should(Succeed())
		return p
	}

	It("is recovered from a lost host by its cell, and central decides nothing", func(ctx SpecContext) {
		m := newMachine(ctx, "connected")
		first := m.starts(ctx)
		before := central.assignments(ctx, Default, m)[0]
		first.lose()
		second := m.runsAt(ctx, first.epoch+1)
		Expect(second.name).NotTo(Equal(first.name))
		first.refused(ctx, eristatus.ReasonFenced)
		m.takeover(ctx, before, second)
		Expect(m.cellFences(ctx, Default)).To(Equal([]string{"2 HostLost"}))
		first.back(ctx)
		m.remove(ctx)
	})

	It("gets a volume back that was taken from it, and keeps it when its cell recovers it", func(ctx SpecContext) {
		m := newMachine(ctx, "returned")
		first := m.starts(ctx)
		data := newVolume(ctx, "returned-data")
		id, boot := string(data.UID), m.Spec.Volumes[0]
		attach := func(list ...computev1alpha1.MachineVolume) {
			GinkgoHelper()
			raw, err := json.Marshal(map[string]any{"spec": map[string]any{"volumes": list}})
			Expect(err).NotTo(HaveOccurred())
			Expect(central.Patch(ctx, m.DeepCopy(), client.RawPatch(types.MergePatchType, raw))).To(Succeed())
		}
		// attached waits until the storage backend gives the volume to the host
		// of p, for that execution, and returns the id of its attachment.
		attached := func(p *placement) (disk string) {
			GinkgoHelper()
			Eventually(func(g Gomega) {
				x := m.instance(ctx, g, p.epoch)
				g.Expect(x.Spec.Volumes).To(HaveLen(2))
				g.Expect(meta.IsStatusConditionTrue(x.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
				a := &runtimev1alpha1.VolumeAttachment{}
				g.Expect(admin.Get(ctx, client.ObjectKey{Namespace: x.Namespace, Name: x.Spec.Volumes[1].AttachmentName}, a)).To(Succeed())
				disk = a.BackendAttachmentID()
				g.Expect(volumes.Usable(disk)).To(BeTrue())
				g.Expect(volumes.Authorization(disk).GetHost().GetName()).To(Equal(p.name))
				g.Expect(p.running(ctx, g)).To(ConsistOf(p.vm))
			}).WithTimeout(recoveryTimeout).Should(Succeed())
			return disk
		}
		refused := func(disk string) {
			GinkgoHelper()
			publish := of(calls, "Publish", func(r *volumeruntimev1alpha1.PublishRequest) bool { return r.GetAttachmentId() == disk })
			Expect(publish).NotTo(BeEmpty())
			_, err := rawVolumes.Publish(ctx, publish[0].req.(*volumeruntimev1alpha1.PublishRequest))
			Expect(err).To(HaveOccurred(), "the attachment of before")
			Expect(volumes.Usable(disk)).To(BeFalse())
		}

		By("adding it")
		with := computev1alpha1.MachineVolume{Name: "data", VolumeRef: computev1alpha1.LocalObjectReference{Name: data.Name}}
		attach(boot, with)
		before := attached(first)
		old := volumes.Delegation(id)

		By("taking it away")
		attach(boot)
		Eventually(func(g Gomega) {
			g.Expect(volumes.Delegation(id).Ended).To(BeTrue())
			g.Expect(volumes.Usable(before)).To(BeFalse())
			g.Expect(m.instance(ctx, g, first.epoch).Spec.Volumes).To(HaveLen(1))
			g.Expect(first.running(ctx, g)).To(ConsistOf(first.vm), "it runs on without it")
		}).WithTimeout(recoveryTimeout).Should(Succeed())

		By("adding it again")
		attach(boot, with)
		again := attached(first)
		Expect(again).NotTo(Equal(before))
		Expect(volumes.Delegation(id).BaseEpoch).To(BeNumerically(">", old.UpToEpoch), "a range of its own")
		refused(before)

		By("losing its host")
		first.lose()
		second := m.runsAt(ctx, first.epoch+1)
		Expect(attached(second)).To(Equal(following(again)))
		refused(again)
		first.back(ctx)
		m.remove(ctx)
		gone(ctx, data)
	})

	// uncut loses the host of a new Machine while the storage backend says that it
	// cut that host off, and did not. It returns the holder that is left there,
	// once the cell waits for it: one writer is what the backend's refusal keeps,
	// and an epoch later the cell would meet the same holder.
	uncut := func(ctx context.Context, name string) (*machine, *placement) {
		GinkgoHelper()
		m := newMachine(ctx, name)
		old := m.starts(ctx)
		DeferCleanup(calls.lose(func(req proto.Message) bool {
			f, ok := req.(*volumeruntimev1alpha1.FenceRequest)
			return ok && f.GetVolumeId() == m.volume && f.GetDelegation() != nil
		}))
		old.lose()
		waits := func(g Gomega) {
			g.Expect(m.epoch(ctx, g)).To(Equal(old.epoch + 1))
			g.Expect(m.cellFences(ctx, g)).To(Equal([]string{"2 HostLost"}), "a cell cuts nobody off because a backend refuses it")
			g.Expect(volumes.Usable(old.disk)).To(BeTrue())
			g.Expect(volumes.Usable(following(old.disk))).To(BeFalse())
			for _, h := range hosts {
				if h != old.host {
					g.Expect(h.running(ctx, g)).NotTo(ContainElement(string(m.instance(ctx, g, old.epoch+1).UID)))
				}
			}
			list := central.assignments(ctx, g, m)
			g.Expect(list).To(HaveLen(1))
			c := meta.FindStatusCondition(list[0].Status.Conditions, runtimev1alpha1.ConditionLocalRecovery)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonInUse))
			g.Expect(c.Message).To(And(ContainSubstring("volume "+name), ContainSubstring(old.disk),
				ContainSubstring(fmt.Sprintf("%s=%d", computev1alpha1.AnnotationRecover, assigned))))
		}
		Eventually(waits).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(waits).WithTimeout(settle).Should(Succeed())
		watch.means("Fence %s is Complete, and the storage backend has volume %s fenced up to 0, not 2", runtimev1alpha1.FenceName(runtimev1alpha1.MachineReference{Name: name, UID: m.UID}, 2), m.volume)
		return m, old
	}

	It("waits at its epoch for a holder that the storage backend did not cut off, says so in central, and runs once the operator recovers it", func(ctx SpecContext) {
		m, old := uncut(ctx, "uncut")
		m.recover(ctx, assigned)
		now := replaced(ctx, m)
		Expect(slices.DeleteFunc(volumes.AttachmentIDs(), func(id string) bool {
			return !volumes.Usable(id) || volumes.Authorization(id).GetVolumeId() != m.volume
		})).
			To(ConsistOf(now.disk), "one usable attachment of the volume")
		old.back(ctx)
		m.remove(ctx)
	})

	It("waits for such a holder no longer than it is there, without a word to its cell", func(ctx SpecContext) {
		m, old := uncut(ctx, "cut-late")
		d := volumes.Delegation(m.volume)
		_, err := rawVolumes.Fence(ctx, &volumeruntimev1alpha1.FenceRequest{VolumeId: m.volume, UpToEpoch: old.epoch,
			Reason: string(runtimev1alpha1.FenceReasonHostLost), HostAddresses: old.opts.StorageAddresses,
			Delegation: &corev1alpha1.DelegationRef{AssignmentUid: d.AssignmentUID, CellUid: d.CellUID}})
		Expect(err).NotTo(HaveOccurred())
		now := m.runsAt(ctx, old.epoch+1)
		Expect(volumes.Usable(old.disk)).To(BeFalse())
		Expect(volumes.Usable(now.disk)).To(BeTrue())
		Eventually(func(g Gomega) { g.Expect(m.localRecovery(ctx, g)).To(BeNil()) }).Should(Succeed())
		Expect(m.cellFences(ctx, Default)).To(Equal([]string{"2 HostLost"}))
		old.back(ctx)
		m.remove(ctx)
	})

	It("stays where it is while more than half of the hosts are lost, and is cut off and runs elsewhere once the operator orders it", func(ctx SpecContext) {
		m := newMachine(ctx, "ordered")
		old := m.starts(ctx)
		// Its own host last, so that its cell never sees that one lost alone.
		away := slices.DeleteFunc(slices.Clone(hosts), func(h *host) bool { return h == old.host })[:hostCount/2]
		for _, h := range away {
			h.lose()
		}
		Eventually(func(g Gomega) {
			for _, h := range away {
				g.Expect(h.lost(ctx, g)).To(BeTrue())
			}
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		old.lose()
		waits := func(g Gomega) {
			c := m.localRecovery(ctx, g)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonHostsLost))
			g.Expect(m.epoch(ctx, g)).To(Equal(old.epoch))
			g.Expect(m.cellFences(ctx, g)).To(BeEmpty())
			g.Expect(central.fences(ctx, g, m)).To(BeEmpty())
			g.Expect(volumes.Usable(old.disk)).To(BeTrue())
			g.Expect(m.route()).To(Equal(old.nic))
		}
		Eventually(waits).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(waits).WithTimeout(settle).Should(Succeed())

		m.recover(ctx, assigned)
		now := replaced(ctx, m)
		Expect(append(away, old.host)).NotTo(ContainElement(now.host))
		Expect(old.running(ctx, Default)).To(ConsistOf(old.vm), "nobody reached the lost host")
		f := central.fences(ctx, Default, m)[0]
		Expect(f.Spec.HostAddresses).To(Equal(old.opts.StorageAddresses))
		Expect(volumes.FencedHostAddresses(m.volume)).To(Equal(old.opts.StorageAddresses), "cut off at the storage")
		Expect(of(calls, "Fence", func(r *networkruntimev1alpha1.FenceRequest) bool {
			return r.GetSubject().GetMachineId() == string(m.UID)
		})).NotTo(BeEmpty(), "and at the network")
		old.refused(ctx, eristatus.ReasonDelegatedToAnother)
		Expect(volumes.StandingHostAddresses(m.volume)).To(Equal(old.opts.StorageAddresses))
		Consistently(func(g Gomega) { g.Expect(central.fences(ctx, g, m)).To(HaveLen(1)) }).WithTimeout(settle).Should(Succeed(), "nobody knows that the host let go")

		By("the hosts coming back: the cell tells central once nothing is left there, and the block goes, and then the Fence")
		for _, h := range append(away, old.host) {
			h.back(ctx)
		}
		Eventually(func(g Gomega) {
			g.Expect(central.fences(ctx, g, m)).To(BeEmpty())
			g.Expect(volumes.StandingHostAddresses(m.volume)).To(BeEmpty())
		}).WithTimeout(recoveryTimeout).Should(Succeed())
		old.refused(ctx, eristatus.ReasonDelegatedToAnother)
		m.remove(ctx)
	})

	It("goes by central's decision when that revokes the delegation in the middle of a recovery", func(ctx SpecContext) {
		m := newMachine(ctx, "revoked")
		first := m.starts(ctx)

		By("a recovery whose new epoch is about to reach the storage backend")
		release := volumes.HoldCall("Publish", m.volume)
		defer release()
		first.lose()
		// The provider gives the held call up after its CallTimeout; the backend
		// still has it. (It repeats the calls of the old epoch too, so any held
		// Publish would not do.)
		var late []backendCall
		Eventually(func() []backendCall {
			late = of(calls, "Publish", func(r *volumeruntimev1alpha1.PublishRequest) bool {
				return r.GetAttachmentId() == following(first.disk)
			})
			return late
		}).WithTimeout(recoveryTimeout).ShouldNot(BeEmpty())
		Expect(status.Code(late[0].err)).To(Equal(codes.DeadlineExceeded))
		Expect(m.epoch(ctx, Default)).To(Equal(first.epoch + 1))

		By("the operator having central recover the Machine")
		m.recover(ctx, assigned)
		Eventually(func(g Gomega) {
			g.Expect(m.fencesMade()).To(ConsistOf(Satisfy(func(f runtimev1alpha1.Fence) bool { return lifecycle.Complete(&f) })))
		}).WithTimeout(recoveryTimeout).Should(Succeed())

		By("the call of the revoked epoch arriving late")
		release()
		replaced(ctx, m)
		_, err := rawVolumes.Publish(ctx, late[0].req.(*volumeruntimev1alpha1.PublishRequest))
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonDelegatedToAnother), "%v", err)
		Consistently(func(g Gomega) { g.Expect(m.epoch(ctx, g)).To(Equal(nextAssigned + 1)) }).WithTimeout(settle).Should(Succeed())
		first.back(ctx)
		m.remove(ctx)
	})

	It("stays revoked where one backend has confirmed it, across a restart of central's controllers", func(ctx SpecContext) {
		m := newMachine(ctx, "partial")
		first := m.starts(ctx)

		By("a revocation that the network backend does not take")
		network.FailCall("Fence", m.nic(), status.Error(codes.Unavailable, "the fabric is away"))
		defer network.FailCall("Fence", m.nic(), nil)
		m.recover(ctx, assigned)
		partial := func(g Gomega) {
			list := central.assignments(ctx, g, m)
			g.Expect(list).To(HaveLen(1), "no new assignment")
			g.Expect(list[0].Status.Delegation.Phase).To(Equal(runtimev1alpha1.DelegationPhaseRevoking))
			g.Expect(list[0].Spec.Epoch).To(Equal(assigned))
			g.Expect(volumes.Delegation(m.volume).Ended).To(BeTrue(), "the storage backend has ended it")
			g.Expect(volumes.Delegation(m.volume).UpToEpoch).To(Equal(lastLocal))
			g.Expect(network.Delegation(m.subject()).Ended).To(BeFalse())
			g.Expect(volumes.Usable(first.disk)).To(BeFalse())
		}
		Eventually(partial).WithTimeout(recoveryTimeout).Should(Succeed())
		fence := central.fences(ctx, Default, m)
		Expect(fence).To(HaveLen(1))

		By("the controllers restarting")
		central.stopControllers()
		central.startControllers()
		Consistently(partial).WithTimeout(2 * settle).Should(Succeed())
		publish := of(calls, "Publish", func(r *volumeruntimev1alpha1.PublishRequest) bool { return r.GetAttachmentId() == first.disk })[0]
		_, err := rawVolumes.Publish(ctx, publish.req.(*volumeruntimev1alpha1.PublishRequest))
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonDelegationEnded), "%v", err)

		By("the network backend coming back")
		network.FailCall("Fence", m.nic(), nil)
		replaced(ctx, m)
		Expect(m.fencesMade()[0].UID).To(Equal(fence[0].UID))
		m.remove(ctx)
	})

	It("is not moved by its cell past the last epoch of the range, and central shows it", func(ctx SpecContext) {
		m := newMachine(ctx, "used-up")
		first := m.starts(ctx)

		// Nobody waits for 1000 recoveries: the record in the cell's etcd is set
		// to the last epoch but one. All that follows is the product's doing: the
		// host of before lets go, that epoch runs, and its host is lost.
		skipTo(ctx, m, lastLocal-1)
		lastButOne := m.runsAt(ctx, lastLocal-1)
		Expect(m.cellFences(ctx, Default)).To(BeEmpty())
		lastButOne.lose()
		last := m.runsAt(ctx, lastLocal)
		lastButOne.back(ctx)
		usedUp := func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m.Machine), got)).To(Succeed())
			for where, conditions := range map[string][]metav1.Condition{
				"cell": m.assignment(ctx, g).Status.Conditions, "central's assignment": central.assignments(ctx, g, m)[0].Status.Conditions, "the Machine": got.Status.Conditions,
			} {
				c := meta.FindStatusCondition(conditions, runtimev1alpha1.ConditionLocalEpochsAvailable)
				g.Expect(c).NotTo(BeNil(), where)
				g.Expect(c.Status).To(Equal(metav1.ConditionFalse), where)
				g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonLocalEpochsUsedUp), where)
				g.Expect(c.Message).To(ContainSubstring("central has to"), where)
			}
		}
		Eventually(usedUp).Should(Succeed())
		Eventually(func(g Gomega) { g.Expect(first.running(ctx, g)).NotTo(ContainElement(first.vm)) }).WithTimeout(recoveryTimeout).Should(Succeed())

		By("the storage backend refusing an epoch above the range")
		beyond := proto.CloneOf(of(calls, "Publish", func(r *volumeruntimev1alpha1.PublishRequest) bool { return r.GetAttachmentId() == last.disk })[0].req.(*volumeruntimev1alpha1.PublishRequest))
		beyond.AttachmentId = following(last.disk)
		beyond.Epoch++
		_, err := rawVolumes.Publish(ctx, beyond)
		Expect(eristatus.Reason(err)).To(Equal(eristatus.ReasonDelegatedRangeExceeded), "%v", err)

		By("its host being lost")
		Eventually(func(g Gomega) { g.Expect(m.cellFences(ctx, g)).To(BeEmpty()) }).Should(Succeed(), "the host of the epoch before let go")
		last.lose()
		Eventually(func(g Gomega) { g.Expect(last.lost(ctx, g)).To(BeTrue()) }).WithTimeout(recoveryTimeout).Should(Succeed())
		Consistently(func(g Gomega) {
			g.Expect(m.epoch(ctx, g)).To(Equal(lastLocal))
			g.Expect(m.cellFences(ctx, g)).To(BeEmpty())
			usedUp(g)
		}).WithTimeout(settle).Should(Succeed())

		By("the operator having central recover it, which gives it a new range")
		m.recover(ctx, assigned)
		replaced(ctx, m)
		Eventually(func(g Gomega) {
			got := &computev1alpha1.Machine{}
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(m.Machine), got)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(got.Status.Conditions, computev1alpha1.ConditionLocalEpochsAvailable)).To(BeTrue())
		}).Should(Succeed())
		last.back(ctx)
		m.remove(ctx)
	})
})

// skipTo sets the epoch that the cell has on record for m, and those of its
// volumes with it, directly in the cell's etcd: the API lets nobody skip one.
func skipTo(ctx context.Context, m *machine, epoch int64) {
	GinkgoHelper()
	etcd, a := cell.Etcd(), m.assignment(ctx, Default)
	resp, err := etcd.Get(ctx, "/registry/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	Expect(err).NotTo(HaveOccurred())
	key := ""
	for _, kv := range resp.Kvs {
		if k := string(kv.Key); strings.Contains(k, "machineinstances") && strings.HasSuffix(k, "/"+a.Namespace+"/"+a.Name) {
			key = k
		}
	}
	Expect(key).NotTo(BeEmpty())
	Eventually(func(g Gomega) {
		got, err := etcd.Get(ctx, key)
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got.Kvs).To(HaveLen(1))
		stored := &runtimev1alpha1.MachineInstance{}
		g.Expect(json.Unmarshal(got.Kvs[0].Value, stored)).To(Succeed())
		x := stored.Status.Execution
		for i := range x.Subjects.Volumes {
			x.Subjects.Volumes[i].UpToEpoch += epoch - x.Epoch
		}
		for _, p := range x.Subjects.Plugins {
			for i := range p.Interfaces {
				p.Interfaces[i].UpToEpoch += epoch - x.Epoch
			}
		}
		x.Epoch = epoch
		raw, err := json.Marshal(stored)
		g.Expect(err).NotTo(HaveOccurred())
		put, err := etcd.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", got.Kvs[0].ModRevision)).Then(clientv3.OpPut(key, string(raw))).Commit()
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(put.Succeeded).To(BeTrue())
	}).WithTimeout(10 * time.Second).Should(Succeed())
}
