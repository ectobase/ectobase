// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package envtest_test

import (
	"context"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
	"github.com/ectobase/ectobase/internal/teststorage"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
)

// stagingCell is the cell whose only host stages volumes on a fake VolumePlugin.
const stagingCell = "cell-c"

var _ = Describe("a host with a VolumePlugin", func() {
	ctx := context.Background()

	It("runs a Machine booting from a Volume imported from an OCI disk artifact, on the device its VolumePlugin staged", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "staging-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		key := func(name string) client.ObjectKey { return client.ObjectKey{Namespace: ns.Name, Name: name} }

		By("starting a third cell, cell-c, whose only host stages volumes on a fake VolumePlugin")
		host := startNamedCell(ctx, stagingCell, "host-c1")
		poolC := func() []*fakeHost { return []*fakeHost{host} }

		By("creating a Volume imported from an OCI disk artifact, whose import takes a while")
		storage.Backend.SetImportDelay(3 * time.Second)
		DeferCleanup(storage.Backend.SetImportDelay, time.Duration(0))
		const ref = "registry.example.com/disks/golden:1"
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "imported"},
			Spec: storagev1alpha1.VolumeSpec{
				VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: teststorage.Class},
				Size:           resource.MustParse("1Gi"),
				Source:         &storagev1alpha1.VolumeSource{Image: &storagev1alpha1.OCIImageSource{Reference: ref}},
			},
		}
		Expect(central.Create(ctx, vol)).To(Succeed())
		m := &computev1alpha1.Machine{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "booted"},
			Spec: computev1alpha1.MachineSpec{
				MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
				CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"golden": stagingCell}},
				Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
				Volumes:         []computev1alpha1.MachineVolume{{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}}},
			},
		}
		// Registered after cell-c, so it runs before cell-c stops.
		releaseAtEnd(m, vol, host.client, poolC)
		Eventually(func(g Gomega) {
			g.Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
			c := meta.FindStatusCondition(vol.Status.Conditions, storagev1alpha1.ConditionReady)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(storagev1alpha1.ReasonImporting))
			g.Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseProvisioning))
		}).Should(Succeed())

		By("booting a Machine from it on cell-c")
		Expect(central.Create(ctx, m)).To(Succeed())
		violation := migrationHolds(vol, m, poolC)
		m = waitRunning(m, 1)
		Expect(m.Status.Host).To(Equal(host.name))
		Expect(central.Get(ctx, client.ObjectKeyFromObject(vol), vol)).To(Succeed())
		Expect(vol.Status.Phase).To(Equal(storagev1alpha1.VolumePhaseAvailable))
		Expect(storage.Backend.Source(string(vol.UID)).GetOci().GetReference()).To(Equal(ref))

		By("checking that the machine got the staged device, not the connection")
		va := &runtimev1alpha1.VolumeAttachment{}
		Expect(central.Get(ctx, key("booted.e1.data"), va)).To(Succeed())
		Expect(host.volumePlugin.AttachmentIDs()).To(Equal([]string{string(va.UID)}))
		Eventually(func(g Gomega) {
			resp, err := host.machines.ListMachines(ctx, &machinev1alpha1.ListMachinesRequest{})
			g.Expect(err).NotTo(HaveOccurred())
			var disk *machinev1alpha1.Volume
			for _, machine := range resp.GetMachines() {
				if machine.GetRef().GetMachineId() != string(m.UID) {
					continue
				}
				for _, v := range machine.GetVolumes() {
					if v.GetName() == "data" {
						disk = v
					}
				}
			}
			g.Expect(disk).NotTo(BeNil())
			g.Expect(disk.GetDevice().GetBlockPath()).To(Equal("/dev/fake/" + string(va.UID)))
			g.Expect(disk.GetDevice().GetConnection()).To(BeNil())
			g.Expect(disk.GetBootOrder()).To(BeEquivalentTo(1))
		}).Should(Succeed())
		Expect(usableHolders(vol, poolC())).To(Equal([]string{host.name + "/" + string(m.UID)}), "the staged disk holds the Volume")

		By("releasing the Machine: its volume is unstaged before its grant goes")
		releaseMachine(m, 1, host.client, poolC())
		Expect(host.volumePlugin.AttachmentIDs()).To(BeEmpty())
		deleteVolume(vol)
		Expect(violation()).NotTo(HaveOccurred())
	})

	It("stays Ready while its VolumePlugin is out: it takes a diskless Machine, and refuses one that needs the plugin's driver until it is back", func() {
		ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{GenerateName: "outage-"}}
		Expect(central.Create(ctx, ns)).To(Succeed())
		host := startNamedCell(ctx, stagingCell, "host-c1")
		hosts := func() []*fakeHost { return []*fakeHost{host} }
		machine := func(name string, volumes ...computev1alpha1.MachineVolume) *computev1alpha1.Machine {
			return &computev1alpha1.Machine{
				ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: name},
				Spec: computev1alpha1.MachineSpec{
					MachineClassRef: computev1alpha1.LocalObjectReference{Name: "small"},
					CellSelector:    &metav1.LabelSelector{MatchLabels: map[string]string{"golden": stagingCell}},
					Interfaces:      []computev1alpha1.MachineInterface{{Name: "eth0", Attachment: computev1alpha1.NetworkAttachmentSource{ClassName: "evpn"}}},
					Volumes:         volumes,
				},
			}
		}
		vol := &storagev1alpha1.Volume{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "disk"},
			Spec:       storagev1alpha1.VolumeSpec{VolumeClassRef: storagev1alpha1.LocalObjectReference{Name: teststorage.Class}, Size: resource.MustParse("1Gi")},
		}
		withDisk := machine("with-disk", computev1alpha1.MachineVolume{Name: "data", VolumeRef: &computev1alpha1.LocalObjectReference{Name: vol.Name}})
		diskless := machine("diskless")
		releaseAtEnd(withDisk, vol, host.client, hosts)

		By("the VolumePlugin failing its check")
		services := host.volumePlugin.Services
		host.volumePlugin.SetIdentity(host.volumePlugin.Provider, nil)
		host.volumePlugin.Restart() // what a process answers GetInfo stands
		Eventually(func(g Gomega) {
			h := &runtimev1alpha1.Host{}
			g.Expect(host.client.Get(ctx, client.ObjectKey{Name: host.name}, h)).To(Succeed())
			g.Expect(meta.IsStatusConditionFalse(h.Status.Conditions, runtimev1alpha1.ConditionVolumePluginsReady)).To(BeTrue())
			g.Expect(meta.IsStatusConditionTrue(h.Status.Conditions, runtimev1alpha1.ConditionReady)).To(BeTrue())
			g.Expect(h.Status.VolumePlugins).To(HaveLen(1))
			g.Expect(h.Status.VolumePlugins[0].Ready).To(BeFalse())
		}).Should(Succeed())

		Expect(central.Create(ctx, vol)).To(Succeed())
		Expect(central.Create(ctx, withDisk)).To(Succeed())
		refused := func(g Gomega) {
			inst := &runtimev1alpha1.MachineInstance{}
			g.Expect(host.client.Get(ctx, client.ObjectKey{Namespace: ns.Name, Name: "with-disk.e1"}, inst)).To(Succeed())
			g.Expect(inst.Spec.HostRef).To(BeNil())
			c := meta.FindStatusCondition(inst.Status.Conditions, runtimev1alpha1.ConditionHostScheduled)
			g.Expect(c).NotTo(BeNil())
			g.Expect(c.Reason).To(Equal(runtimev1alpha1.ReasonProviderIneligible))
			g.Expect(c.Message).To(ContainSubstring("volume plugin fake.ectobase.dev, which serves driver fake, fails its check"))
		}
		Eventually(refused).Should(Succeed())

		Expect(central.Create(ctx, diskless)).To(Succeed())
		diskless = waitRunning(diskless, 1)
		Expect(diskless.Status.Host).To(Equal(host.name))
		refused(Default)
		Expect(host.volumePlugin.AttachmentIDs()).To(BeEmpty())

		By("the VolumePlugin coming back")
		host.volumePlugin.SetIdentity(host.volumePlugin.Provider, services)
		host.volumePlugin.Restart() // what a process answers GetInfo stands
		withDisk = waitRunning(withDisk, 1)
		Expect(host.volumePlugin.AttachmentIDs()).To(HaveLen(1))

		releaseMachine(diskless, 1, host.client, hosts())
		releaseMachine(withDisk, 1, host.client, hosts())
		deleteVolume(vol)
	})
})
