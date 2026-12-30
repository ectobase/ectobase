// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/spf13/cobra"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/duration"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	runtimev1alpha1 "github.com/ectobase/ectobase/api/runtime/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/guestactivation"
)

// central is the name that status.responsible has for central.
const central = "central"

// report is what status shows. Its JSON is for scripts.
type report struct {
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	State     string `json:"state"`
	// Power is what the VM should be: On or Off.
	Power    string `json:"power"`
	Deleting bool   `json:"deleting,omitempty"`
	Class    string `json:"class"`
	Host     string `json:"host,omitempty"`
	Cell     string `json:"cell,omitempty"`
	// Responsible is who starts and recovers the VM: a cell or central. It is empty while
	// the VM changes hands, to MovingTo.
	Responsible    string `json:"responsible,omitempty"`
	MovingTo       string `json:"movingTo,omitempty"`
	Epoch          int64  `json:"epoch,omitempty"`
	ExecutionEpoch int64  `json:"executionEpoch,omitempty"`
	// Selector is which cells the VM may run in; empty is all.
	Selector string        `json:"cellSelector,omitempty"`
	Disks    []disk        `json:"disks"`
	Networks []networkLink `json:"networks"`
	// WaitsFor is empty if the VM is as it should be.
	WaitsFor []finding `json:"waitsFor"`
	// Notes are worth knowing, and nothing waits for them.
	Notes []finding `json:"notes,omitempty"`
	// OldSince is since when central does not hear from the cell. What the report says of
	// the VM is then from before that.
	OldSince *metav1.Time `json:"oldSince,omitempty"`
	// NotReadable is what the user may not read, and what is not known because of that.
	NotReadable []string `json:"notReadable,omitempty"`
}

type disk struct {
	Name   string `json:"name"`
	Volume string `json:"volume"`
	State  string `json:"state"`
	Size   string `json:"size,omitempty"`
	// Serial is how the guest finds it.
	Serial   string `json:"serial,omitempty"`
	Attached bool   `json:"attached"`
	Message  string `json:"message,omitempty"`
}

type networkLink struct {
	Name    string `json:"name"`
	Class   string `json:"class"`
	Network string `json:"network,omitempty"`
}

// finding is a condition of an object, and what it means. It has no condition if the object is
// not there.
type finding struct {
	// Object is where the condition is, as kubectl names it.
	Object    string `json:"object"`
	Condition string `json:"condition,omitempty"`
	Status    string `json:"status,omitempty"`
	Reason    string `json:"reason,omitempty"`
	Message   string `json:"message,omitempty"`
	// Means says it in plain words, and Do what the reader can do.
	Means string `json:"means"`
	Do    string `json:"do,omitempty"`
}

func (a *app) statusCommand() *cobra.Command {
	output := ""
	cmd := &cobra.Command{
		Use:   "status VM",
		Short: "Show where a VM runs, and what it waits for",
		Long: `Status shows where a VM runs, who is responsible for it, its disks and networks, and
in plain words what it waits for and what you can do. With each it shows the condition
and its reason, which the documentation explains.

It needs the right to read the Machine and its Volumes. It says what else
you may not read. The exit status is 0 also if the VM waits for something: use -o json
in scripts.`,
		Example: "  ectoctl status web\n  ectoctl status web -o json | jq '.waitsFor'",
		Args:    exact(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			if output != "" && output != "json" {
				return usagef("--output must be json, or left out")
			}
			t, err := a.connect()
			if err != nil {
				return err
			}
			r, err := t.report(cmd.Context(), args[0])
			if err != nil {
				return err
			}
			if output == "json" {
				e := json.NewEncoder(a.Out)
				e.SetIndent("", "  ")
				return e.Encode(r)
			}
			r.print(a.Out)
			return nil
		},
	}
	cmd.Flags().StringVarP(&output, "output", "o", "", "json for scripts. Empty is text for people.")
	return cmd
}

// report gathers what there is about the Machine name. Each object is read by its name.
func (t *target) report(ctx context.Context, name string) (*report, error) {
	m, err := t.client.ComputeV1alpha1().Machines(t.ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, t.missing(err, "Machine", name, atCentral)
	}
	r := &report{Namespace: m.Namespace, Name: m.Name, State: string(m.Status.State), Power: string(m.Spec.Power),
		Deleting: !m.DeletionTimestamp.IsZero(), Class: m.Spec.MachineClassRef.Name, Host: m.Status.Host,
		Epoch: m.Status.Epoch, ExecutionEpoch: m.Status.ExecutionEpoch,
		Disks: []disk{}, Networks: []networkLink{}, WaitsFor: []finding{}}
	if r.State == "" {
		r.State = string(computev1alpha1.MachineStatePending)
	}
	if r.Power == "" {
		r.Power = string(computev1alpha1.PowerOn)
	}
	if m.Spec.CellSelector != nil {
		r.Selector = metav1.FormatLabelSelector(m.Spec.CellSelector)
	}
	if who := m.Status.Responsible; who != nil {
		r.Responsible, r.MovingTo = who.Name, who.MovingTo
	}
	if r.Responsible != central {
		r.Cell = r.Responsible
	}
	r.machine(m)

	// What the cell says of it.
	if m.Status.Epoch > 0 {
		assignment := fmt.Sprintf("%s.e%d", m.Name, m.Status.Epoch)
		inst, err := t.client.RuntimeV1alpha1().MachineInstances(t.ns).Get(ctx, assignment, metav1.GetOptions{})
		switch {
		case err == nil:
			if inst.Spec.CellRef != nil {
				r.Cell = inst.Spec.CellRef.Name
			}
			r.assignment(inst)
		case apierrors.IsForbidden(err):
			r.NotReadable = append(r.NotReadable, "what its cell says of it (machineinstance "+assignment+")")
		case !apierrors.IsNotFound(err):
			return nil, err
		}
	}
	if err := t.disks(ctx, m, r); err != nil {
		return nil, err
	}
	for _, i := range m.Spec.Interfaces {
		l := networkLink{Name: i.Name, Class: i.Attachment.ClassName}
		if ref := i.Attachment.Ref; ref != nil {
			l.Network = ref.Kind + " " + ref.Name
		}
		r.Networks = append(r.Networks, l)
	}
	if err := t.cell(ctx, r); err != nil {
		return nil, err
	}
	r.guestDevices(m)
	return r, nil
}

func (r *report) guestDevices(m *computev1alpha1.Machine) {
	p := m.Status.GuestActivationPending
	if p == nil || r.OldSince != nil || m.Status.State != computev1alpha1.MachineStateRunning ||
		p.ObservedGeneration != m.Generation || !guestactivation.OwnsExecution(m, p.ExecutionEpoch) ||
		!guestactivation.Fresh(p.ObservedAt.Time, time.Now()) {
		return
	}
	var devices []string
	for _, name := range p.Volumes {
		if !slices.ContainsFunc(r.Disks, func(d disk) bool { return d.Name == name && d.Volume != "" && d.Attached }) {
			return
		}
		devices = append(devices, "disk "+name)
	}
	for _, name := range p.Interfaces {
		if !slices.ContainsFunc(r.Networks, func(n networkLink) bool { return n.Name == name }) {
			return
		}
		devices = append(devices, "interface "+name)
	}
	if len(devices) == 0 {
		return
	}
	r.Notes = append(r.Notes, finding{Object: machine + " " + m.Name, Reason: "GuestActivationNotObserved",
		Means: "the host has yet to see the guest driver activate " + strings.Join(devices, ", "),
		Do:    "check inside the guest. If a device is missing, scan for it there. If needed, plan a restart of the VM."})
}

// machine takes over what m's conditions say.
func (r *report) machine(m *computev1alpha1.Machine) {
	object := machine + " " + m.Name
	for _, c := range m.Status.Conditions {
		switch {
		case c.Type == computev1alpha1.ConditionEvictionRequested:
			if c.Status != metav1.ConditionTrue {
				continue
			}
			// A controller's message can itself ask for deletion, even
			// when the Machine has since withdrawn External.
			c.Message = ""
			f := explain(object, c)
			if drainMatchesMachine(m, c) {
				r.WaitsFor = append(r.WaitsFor, f)
			} else {
				f.Means, f.Do = unconfirmedDrain.means, unconfirmedDrain.do
				r.Notes = append(r.Notes, f)
			}
		case c.Type == computev1alpha1.ConditionNetworkChangePending:
			// The VM has a network, and needs nothing now.
			r.Notes = append(r.Notes, explain(object, c))
		case c.Status == metav1.ConditionTrue:
		case c.Type == computev1alpha1.ConditionLiveMigratable:
			// The VM runs, and needs nothing now.
			r.Notes = append(r.Notes, explain(object, c))
		case c.Type == computev1alpha1.ConditionMigration && c.Reason == computev1alpha1.ReasonRolledBack:
			// It says how the last move ended, and stays.
			r.Notes = append(r.Notes, explain(object, c))
		default:
			r.WaitsFor = append(r.WaitsFor, explain(object, c))
		}
	}
}

// drainMatchesMachine checks only the Machine. Its host or cell
// can already have taken the drain back.
func drainMatchesMachine(m *computev1alpha1.Machine, c metav1.Condition) bool {
	return m.DeletionTimestamp.IsZero() && m.Spec.EvictionStrategy == computev1alpha1.EvictionStrategyExternal &&
		m.Generation > 0 && c.ObservedGeneration == m.Generation &&
		(c.Reason == computev1alpha1.ReasonHostDrain || c.Reason == computev1alpha1.ReasonCellDrain)
}

// assignment takes over what only the assignment says. The rest of it is on the Machine too.
func (r *report) assignment(inst *runtimev1alpha1.MachineInstance) {
	object := "machineinstance " + inst.Name
	for _, c := range inst.Status.Conditions {
		switch f := explain(object, c); {
		case c.Type == runtimev1alpha1.ConditionLocalRecovery && c.Status == metav1.ConditionFalse,
			c.Type == runtimev1alpha1.ConditionStopOverdue && c.Status == metav1.ConditionTrue,
			c.Type == runtimev1alpha1.ConditionDelivered && c.Status != metav1.ConditionTrue:
			r.WaitsFor = append(r.WaitsFor, f)
		case c.Type == runtimev1alpha1.ConditionLocalRecovery && c.Status == metav1.ConditionTrue,
			c.Type == runtimev1alpha1.ConditionInterfacesPlugged && c.Status == metav1.ConditionFalse,
			c.Type == runtimev1alpha1.ConditionReady && c.Status == metav1.ConditionTrue &&
				(c.Reason == runtimev1alpha1.ReasonVolumeNotPlugged || c.Reason == runtimev1alpha1.ReasonVolumeDetachFailed):
			r.Notes = append(r.Notes, f)
		}
	}
}

func (t *target) disks(ctx context.Context, m *computev1alpha1.Machine, r *report) error {
	uids := make([]types.UID, len(m.Spec.Volumes))
	for i, v := range m.Spec.Volumes {
		d := disk{Name: v.Name, Volume: v.VolumeRef.Name}
		volume, err := t.client.StorageV1alpha1().Volumes(t.ns).Get(ctx, d.Volume, metav1.GetOptions{})
		switch {
		case apierrors.IsNotFound(err):
			d.State = "does not exist"
			// The Machine may say it only as what follows from it.
			r.WaitsFor = slices.Insert(r.WaitsFor, 0, finding{Object: "volume " + d.Volume, Means: "there is no Volume " + d.Volume + " for its disk " + d.Name,
				Do: "create it, or take the disk out of spec.volumes."})
		case apierrors.IsForbidden(err):
			d.State = "?"
			r.NotReadable = append(r.NotReadable, "its disk "+d.Name+" (volume "+d.Volume+")")
		case err != nil:
			return err
		default:
			uids[i] = volume.UID
			d.State = diskState(volume, m.UID)
			size := volume.Spec.Size
			if volume.Status.Capacity != nil {
				size = *volume.Status.Capacity
			}
			d.Size = size.String()
			if v.VolumeUID != "" && v.VolumeUID != volume.UID {
				d.State += ", not the one that is expected"
			} else {
				r.volume(volume, d.Name, m.UID)
			}
		}
		r.Disks = append(r.Disks, d)
	}
	r.inVM(m, uids)
	return nil
}

// inVM adds to r.Disks, which are m's spec.volumes, what the VM has of them, and after them
// those that m gave up and that are not off its host. uids are those of the Volumes, empty
// where it is not known: the status may still be of another Volume of that name.
func (r *report) inVM(m *computev1alpha1.Machine, uids []types.UID) {
	known := make([]bool, len(r.Disks))
	for _, v := range m.Status.Volumes {
		i := slices.IndexFunc(m.Spec.Volumes, func(s computev1alpha1.MachineVolume) bool { return s.Name == v.Name })
		if i >= 0 && !known[i] && (v.VolumeUID == "" || uids[i] == "" || uids[i] == v.VolumeUID) {
			known[i] = true
			r.Disks[i].Serial, r.Disks[i].Attached, r.Disks[i].Message = v.Serial, v.Attached, v.Message
			continue
		}
		if v.VolumeUID != "" {
			r.Disks = append(r.Disks, disk{Name: v.Name, State: diskRemoved, Serial: v.Serial, Attached: v.Attached, Message: v.Message})
		}
	}
}

// diskState is the state of the Volume v as a disk of the Machine with the UID machine.
func diskState(v *storagev1alpha1.Volume, machine types.UID) string {
	state := string(v.Status.Phase)
	switch {
	case !v.DeletionTimestamp.IsZero():
		state = "Deleting"
	case state == "":
		state = string(storagev1alpha1.VolumePhasePending)
	}
	if h := v.Status.Holder; h != nil && h.UID != machine {
		state += ", Machine " + h.Name + " has it"
	}
	return state
}

// diskRemoved is the state of a disk that is not in spec.volumes any more.
const diskRemoved = "removed"

// line is d for a person. runs: the VM has a host, so a disk that it lacks is worth a word.
func (d disk) line(runs bool) string {
	text := d.Name + ": " + d.State
	if d.Volume != "" {
		text = strings.TrimSpace(fmt.Sprintf("%s: volume %s, %s %s", d.Name, d.Volume, d.State, d.Size))
	}
	if d.Serial != "" {
		text += ", serial " + d.Serial
	}
	switch {
	case d.State == diskRemoved && d.Attached:
		text += ", still in the VM"
	case d.State == diskRemoved:
		text += ", not off its host yet"
	case !d.Attached && runs:
		text += ", not in the VM"
	default:
		return text
	}
	if d.Message != "" {
		text += ": " + d.Message
	}
	return text
}

// volume takes over what the Volume v says, which is the disk name of the Machine with the UID
// machine.
func (r *report) volume(v *storagev1alpha1.Volume, name string, machine types.UID) {
	object := "volume " + v.Name
	// The Machine that has it uses it as before, and waits for nothing.
	kept := !v.DeletionTimestamp.IsZero() && v.Status.Holder != nil && v.Status.Holder.UID == machine
	if kept {
		r.Notes = append(r.Notes, finding{Object: object,
			Means: "its disk " + name + " is being deleted. The VM keeps it, and its data goes with the VM, or once the VM no longer names it in spec.volumes",
			Do:    "copy what you still need from inside the VM. A deletion cannot be taken back."})
	}
	for _, c := range v.Status.Conditions {
		switch {
		case kept && c.Type == storagev1alpha1.ConditionReady && c.Reason == storagev1alpha1.ReasonInUse:
		case c.Type == storagev1alpha1.ConditionLastWritesMissing:
			if c.Status == metav1.ConditionTrue {
				r.Notes = append(r.Notes, explain(object, c))
			}
		case c.Status != metav1.ConditionTrue:
			r.WaitsFor = append(r.WaitsFor, explain(object, c))
		}
	}
}

// cell says whether central still hears from the VM's cell: what it knows of the VM comes
// from there.
func (t *target) cell(ctx context.Context, r *report) error {
	if r.Cell == "" {
		return nil
	}
	c, err := t.client.ComputeV1alpha1().ComputeCells().Get(ctx, r.Cell, metav1.GetOptions{})
	switch {
	case apierrors.IsForbidden(err):
		r.NotReadable = append(r.NotReadable, "whether central still hears from "+r.Cell+" (computecell "+r.Cell+"): if it does not, all this is old")
		return nil
	case apierrors.IsNotFound(err):
		return nil
	case err != nil:
		return err
	}
	if connected := meta.FindStatusCondition(c.Status.Conditions, computev1alpha1.ConditionConnected); connected != nil && connected.Status == metav1.ConditionFalse {
		r.OldSince = &connected.LastTransitionTime
	}
	return nil
}

// where is where the VM is.
func (r *report) where() string {
	switch {
	case r.Host != "" && r.Cell != "":
		return "host " + r.Host + " in the cell " + r.Cell
	case r.Host != "":
		return "host " + r.Host
	case r.Cell != "":
		return "no host yet, in the cell " + r.Cell
	default:
		return "nowhere yet"
	}
}

func (r *report) print(out io.Writer) {
	line := func(name, text string) { _, _ = fmt.Fprintf(out, "  %-13s %s\n", name, text) }
	state := r.State
	if r.Deleting {
		state += ", is being deleted"
	}
	if r.Power == string(computev1alpha1.PowerOff) && r.State != string(computev1alpha1.MachineStateStopped) {
		state += ", is to be off"
	}
	_, _ = fmt.Fprintf(out, "%s: %s\n", r.Name, state)
	if r.OldSince != nil {
		_, _ = fmt.Fprintln(out, wrap(fmt.Sprintf("This is old: central has not heard from the cell %s for %s. The VM may run on there, and central does not see what changes.",
			r.Cell, duration.HumanDuration(time.Since(r.OldSince.Time))), "  "))
	}
	where := r.where()
	if r.ExecutionEpoch > 0 {
		where += fmt.Sprintf(" (epoch %d)", r.ExecutionEpoch)
	}
	place := "Runs on"
	if r.State != string(computev1alpha1.MachineStateRunning) {
		place = "Place"
	}
	line(place, where)
	switch {
	case r.Responsible == "" && r.MovingTo != "":
		line("Responsible", "nobody for the moment: it goes to "+r.MovingTo)
	case r.Responsible == central:
		line("Responsible", "central, which looks for a place")
	case r.Responsible != "":
		line("Responsible", r.Responsible+", which starts it, and recovers it if its host is lost")
	}
	line("Class", r.Class)
	if r.Selector != "" {
		line("Cells", "only with "+r.Selector)
	}
	for i, d := range r.Disks {
		line(first(i, "Disks"), d.line(r.Host != ""))
	}
	for i, n := range r.Networks {
		text := n.Name + ": class " + n.Class
		if n.Network != "" {
			text += ", " + n.Network
		}
		line(first(i, "Networks"), text)
	}
	_, _ = fmt.Fprintln(out)
	switch {
	case len(r.WaitsFor) > 0:
		_, _ = fmt.Fprintln(out, "It waits:")
		printFindings(out, r.WaitsFor)
	case r.settled():
		_, _ = fmt.Fprintln(out, "It waits for nothing.")
	default:
		_, _ = fmt.Fprintln(out, "It is on its way, and nothing reports a problem.")
	}
	if len(r.Notes) > 0 {
		_, _ = fmt.Fprintln(out, "\nAlso:")
		printFindings(out, r.Notes)
	}
	if len(r.NotReadable) > 0 {
		_, _ = fmt.Fprintln(out, "\nYou may not read:")
		for _, n := range r.NotReadable {
			_, _ = fmt.Fprintln(out, wrap("- "+n, "  "))
		}
	}
}

// settled reports whether the VM is as its user wants it.
func (r *report) settled() bool {
	if r.Deleting {
		return false
	}
	if r.Power == string(computev1alpha1.PowerOff) {
		return r.State == string(computev1alpha1.MachineStateStopped) || r.State == string(computev1alpha1.MachineStateTerminated)
	}
	return r.State == string(computev1alpha1.MachineStateRunning)
}

func printFindings(out io.Writer, all []finding) {
	for _, f := range all {
		_, _ = fmt.Fprintln(out, wrap("- "+f.Means, "  "))
		if f.Condition != "" {
			_, _ = fmt.Fprintln(out, wrap(fmt.Sprintf("%s: %s=%s/%s", f.Object, f.Condition, f.Status, f.Reason), "    "))
		}
		if f.Message != "" {
			_, _ = fmt.Fprintln(out, wrap("\""+f.Message+"\"", "    "))
		}
		if f.Do != "" {
			_, _ = fmt.Fprintln(out, wrap("What to do: "+f.Do, "    "))
		}
	}
}

func first(i int, name string) string {
	if i == 0 {
		return name
	}
	return ""
}

// width is where text is broken.
const width = 100

// wrap breaks text into lines that begin with indent. One that begins with "- " hangs.
func wrap(text, indent string) string {
	var lines []string
	line := indent
	hang := indent
	if strings.HasPrefix(text, "- ") {
		hang += "  "
	}
	for i, w := range strings.Fields(text) {
		switch {
		case i == 0:
			line += w
		case len(line)+1+len(w) > width:
			lines = append(lines, line)
			line = hang + w
		default:
			line += " " + w
		}
	}
	return strings.Join(append(lines, line), "\n")
}

// condition is a condition in one line, for a wait: what it means, and its message.
func (f finding) line() string {
	s := fmt.Sprintf("%s (%s=%s/%s", f.Means, f.Condition, f.Status, f.Reason)
	if f.Message != "" {
		s += ": " + f.Message
	}
	return s + ")"
}

// waits is what m waits for, in one line; "" for nothing.
func waits(m *computev1alpha1.Machine) string {
	r := &report{}
	r.machine(m)
	lines := make([]string, 0, len(r.WaitsFor))
	for _, f := range r.WaitsFor {
		lines = append(lines, f.line())
	}
	return strings.Join(slices.Compact(lines), "; ")
}
