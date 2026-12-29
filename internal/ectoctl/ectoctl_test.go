// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package ectoctl

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	computev1alpha1 "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storagev1alpha1 "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/internal/controllers/cell"
)

// TestWords: every reason that the API has for a condition which only a Machine has, or its
// assignment, has words of its own, and no words are for a reason that the API does not have.
func TestWords(t *testing.T) {
	reasons := map[string]bool{}
	for _, dir := range []string{"../../api/compute/v1alpha1", "../../api/runtime/v1alpha1", "../../api/storage/v1alpha1", "../../api/runtime"} {
		files, err := filepath.Glob(filepath.Join(dir, "*.go"))
		if err != nil || len(files) == 0 {
			t.Fatalf("%s has no code: %v", dir, err)
		}
		for _, file := range files {
			f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
			if err != nil {
				t.Fatal(err)
			}
			ast.Inspect(f, func(n ast.Node) bool {
				v, ok := n.(*ast.ValueSpec)
				if !ok {
					return true
				}
				for i, name := range v.Names {
					if !strings.HasPrefix(name.Name, "Reason") && !strings.HasPrefix(name.Name, "Condition") || i >= len(v.Values) {
						continue
					}
					if l, ok := v.Values[i].(*ast.BasicLit); ok {
						value, _ := strconv.Unquote(l.Value)
						reasons[value] = true
					}
				}
				return true
			})
		}
	}
	for k, w := range meanings {
		condition, reason, _ := strings.Cut(k, "/")
		if !reasons[condition] || reason != "*" && !reasons[reason] {
			t.Errorf("the API has no %s", k)
		}
		if w.means == "" || strings.HasSuffix(w.means, ".") || w.do != "" && !strings.HasSuffix(w.do, ".") {
			t.Errorf("%s: %q, %q", k, w.means, w.do)
		}
	}
	for condition, all := range map[string][]string{
		"Migration": {computev1alpha1.ReasonPreparing, computev1alpha1.ReasonMigrating, computev1alpha1.ReasonSwitchingOver, computev1alpha1.ReasonRollingBack,
			computev1alpha1.ReasonStopping, computev1alpha1.ReasonRolledBack, computev1alpha1.ReasonBlocked, computev1alpha1.ReasonQueued},
		"Recovery": {computev1alpha1.ReasonFencing, computev1alpha1.ReasonFenceFailed, computev1alpha1.ReasonAwaitingOperator, computev1alpha1.ReasonHostsLost,
			computev1alpha1.ReasonReleasing, computev1alpha1.ReasonAdvancing, computev1alpha1.ReasonBackingOff, computev1alpha1.ReasonAwaitingExclusion,
			computev1alpha1.ReasonVolumeUIDMismatch},
		"VolumesReady":    {computev1alpha1.ReasonVolumeUIDMismatch},
		"DelegationReady": {computev1alpha1.ReasonVolumeUIDMismatch},
	} {
		for _, reason := range all {
			if _, ok := meanings[condition+"/"+reason]; !ok {
				t.Errorf("%s/%s has no words", condition, reason)
			}
		}
	}

	// A reason without words is shown all the same.
	f := explain("machine web", metav1.Condition{Type: "Novel", Status: metav1.ConditionFalse, Reason: "Unheard", Message: "of"})
	if f.Reason != "Unheard" || f.Message != "of" || f.Means == "" {
		t.Errorf("%+v", f)
	}
}

// TestTakes: a cell takes VMs by the same rules as for central.
func TestTakes(t *testing.T) {
	if !slices.Equal(slices.Sorted(slices.Values(placeable)), slices.Sorted(slices.Values(cell.PlaceableConditions))) {
		t.Errorf("central wants %v, and ectoctl says %v", cell.PlaceableConditions, placeable)
	}
	c := &computev1alpha1.ComputeCell{Spec: computev1alpha1.ComputeCellSpec{Lifecycle: computev1alpha1.CellActive}}
	for _, name := range placeable {
		if got := takes(c); got != "no: "+name+" is not known" {
			t.Errorf("without %s it says %q", name, got)
		}
		c.Status.Conditions = append(c.Status.Conditions, metav1.Condition{Type: name, Status: metav1.ConditionTrue})
	}
	if ok, _ := cell.Placeable(c); !ok || takes(c) != "yes" {
		t.Errorf("a cell that is ready takes VMs: %v, %q", ok, takes(c))
	}
	c.Spec.Revoked = true
	if ok, _ := cell.Placeable(c); ok || takes(c) != "no: revoked" {
		t.Errorf("a revoked cell takes none: %v, %q", ok, takes(c))
	}
}

// TestSelectorPatch: what the patch leads to is the new selector, whatever the old one had.
func TestSelectorPatch(t *testing.T) {
	expression := []metav1.LabelSelectorRequirement{{Key: "zone", Operator: metav1.LabelSelectorOpExists}}
	all := []*metav1.LabelSelector{
		nil,
		{},
		{MatchLabels: map[string]string{"cell": "a"}},
		{MatchLabels: map[string]string{"cell": "b", "zone": "1"}},
		{MatchExpressions: expression},
		{MatchLabels: map[string]string{"zone": "1"}, MatchExpressions: expression},
	}
	for _, from := range all {
		for _, to := range all {
			patch := object(t, map[string]any{"cellSelector": selectorPatch(from, to)})
			got := merge(object(t, map[string]any{"cellSelector": from}), patch)["cellSelector"]
			s, _ := got.(map[string]any)
			for k, v := range s {
				if m, ok := v.(map[string]any); ok && len(m) == 0 {
					delete(s, k)
				}
			}
			a, _ := json.Marshal(got)
			b, _ := json.Marshal(object(t, map[string]any{"cellSelector": to})["cellSelector"])
			if !bytes.Equal(a, b) {
				t.Errorf("%v to %v: %s, want %s", from, to, a, b)
			}
		}
	}
}

func object(t *testing.T, v any) map[string]any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	m := map[string]any{}
	if err := json.Unmarshal(b, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// merge is a JSON merge patch (RFC 7386).
func merge(target, patch map[string]any) map[string]any {
	if target == nil {
		target = map[string]any{}
	}
	for k, v := range patch {
		switch v := v.(type) {
		case nil:
			delete(target, k)
		case map[string]any:
			inner, _ := target[k].(map[string]any)
			target[k] = merge(inner, v)
		default:
			target[k] = v
		}
	}
	if target["cellSelector"] == nil {
		delete(target, "cellSelector")
	}
	return target
}

func TestQuote(t *testing.T) {
	for in, want := range map[string]string{
		"a.example/b=c": "a.example/b=c", "": "''", "two words": "'two words'", "it's": `'it'\''s'`, "$(id)": "'$(id)'", `{"a":1}`: `'{"a":1}'`,
	} {
		if got := quote(in); got != want {
			t.Errorf("%q: %s, want %s", in, got, want)
		}
	}
}

func TestWrap(t *testing.T) {
	for line := range strings.Lines(wrap("- "+strings.Repeat("word ", 60), "  ")) {
		if len(strings.TrimSuffix(line, "\n")) > width || !strings.HasPrefix(line, "  ") {
			t.Errorf("%q", line)
		}
	}
}

// TestArrived: how an earlier move ended is no answer to this one.
func TestArrived(t *testing.T) {
	at := func(epoch int64, reason, message string, end int64) *computev1alpha1.Machine {
		m := &computev1alpha1.Machine{}
		m.Status.Epoch, m.Status.Host, m.Status.State = epoch, "h", computev1alpha1.MachineStateRunning
		m.Status.Responsible = &computev1alpha1.MachineResponsibility{Name: "cell-2"}
		m.Status.Migration = &computev1alpha1.MachineMigrationStatus{EndTime: &metav1.Time{Time: time.Unix(end, 0)}}
		status := metav1.ConditionFalse
		if reason == computev1alpha1.ReasonSucceeded {
			status = metav1.ConditionTrue
		}
		m.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionMigration, Status: status, Reason: reason, Message: message}}
		return m
	}
	for name, c := range map[string]struct {
		before, now *computev1alpha1.Machine
		done, fresh bool
		refusal     string
	}{
		"an earlier one was given up":    {at(1, "RolledBack", "cancelled", 1), at(1, "RolledBack", "cancelled", 1), false, false, ""},
		"this one was given up":          {at(1, "RolledBack", "cancelled", 1), at(1, "RolledBack", "cancelled", 2), false, true, "RolledBack: cancelled"},
		"it is refused":                  {at(1, "Succeeded", "", 1), at(1, "Blocked", "off", 1), false, true, "Blocked: off"},
		"it is refused as the last time": {at(1, "Blocked", "off", 1), at(1, "Blocked", "off", 1), false, false, "Blocked: off"},
		"it is there":                    {at(1, "Succeeded", "", 1), at(2, "Succeeded", "", 2), true, false, ""},
		"not yet begun":                  {at(1, "Succeeded", "", 1), at(1, "Succeeded", "", 1), false, false, ""},
	} {
		done, refusal, fresh := (&move{before: c.before}).arrived(c.now)
		if done != c.done || refusal != c.refusal || fresh != c.fresh {
			t.Errorf("%s: %v, %q, %v", name, done, refusal, fresh)
		}
	}
}

// TestNetworkChangePending: the VM has a network, so it waits for nothing.
func TestNetworkChangePending(t *testing.T) {
	m := &computev1alpha1.Machine{}
	m.Status.Conditions = []metav1.Condition{{Type: computev1alpha1.ConditionNetworkChangePending, Status: metav1.ConditionTrue, Reason: computev1alpha1.ReasonOfflineMoveNeeded, Message: "eth0"}}
	r := &report{}
	r.machine(m)
	if len(r.WaitsFor) != 0 || len(r.Notes) != 1 || r.Notes[0].Message != "eth0" || !strings.Contains(r.Notes[0].Do, "ectoctl move") {
		t.Errorf("it waits for %+v, with the notes %+v", r.WaitsFor, r.Notes)
	}
}

// TestDisksInTheVM: each disk with what the VM has of it, and one that is not off its host
// after them, also if another has its name.
func TestDisksInTheVM(t *testing.T) {
	m := &computev1alpha1.Machine{}
	m.Spec.Volumes = []computev1alpha1.MachineVolume{{Name: "root"}, {Name: "data"}, {Name: "logs"}}
	m.Status.Volumes = []computev1alpha1.MachineVolumeStatus{
		{Name: "root", VolumeUID: "u-root", Serial: "s-root", Attached: true},
		{Name: "data", VolumeUID: "u-old", Serial: "s-old", Attached: true, Message: "it waits for the guest"},
		{Name: "gone", VolumeUID: "u-gone", Serial: "s-gone", Message: "no monitor answers"},
		{Name: "never"},
	}
	r := &report{Disks: []disk{{Name: "root", Volume: "web-root", State: "Bound", Size: "10Gi"}, {Name: "data", Volume: "web-data", State: "Bound", Size: "1Gi"}, {Name: "logs", Volume: "web-logs", State: "?"}}}
	r.inVM(m, []types.UID{"u-root", "u-data", ""})
	var got []string
	for _, d := range r.Disks {
		got = append(got, d.line(true))
	}
	want := []string{
		"root: volume web-root, Bound 10Gi, serial s-root",
		"data: volume web-data, Bound 1Gi, not in the VM",
		"logs: volume web-logs, ?, not in the VM",
		"data: removed, serial s-old, still in the VM: it waits for the guest",
		"gone: removed, serial s-gone, not off its host yet: no monitor answers",
	}
	if !slices.Equal(got, want) {
		t.Errorf("got\n%s\nwant\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := r.Disks[1].line(false); got != "data: volume web-data, Bound 1Gi" {
		t.Errorf("a VM without a host: %q", got)
	}
}

// TestDeletedDisk: the VM that has a Volume that is being deleted waits for nothing, and is
// told what becomes of the data. For another one nothing is promised.
func TestDeletedDisk(t *testing.T) {
	now := metav1.Now()
	v := &storagev1alpha1.Volume{ObjectMeta: metav1.ObjectMeta{Name: "web-data", DeletionTimestamp: &now}}
	v.Status.Phase = storagev1alpha1.VolumePhaseAvailable
	v.Status.Holder = &storagev1alpha1.VolumeHolder{Name: "web", UID: "u-web"}
	v.Status.Conditions = []metav1.Condition{
		{Type: storagev1alpha1.ConditionReady, Status: metav1.ConditionFalse, Reason: storagev1alpha1.ReasonInUse, Message: "being deleted, once Machine web has let it go"},
		{Type: storagev1alpha1.ConditionFenceIntegrity, Status: metav1.ConditionFalse, Reason: "Broken"},
	}
	if got := diskState(v, "u-web"); got != "Deleting" {
		t.Errorf("its disk is %q", got)
	}
	if got := diskState(v, "u-other"); got != "Deleting, Machine web has it" {
		t.Errorf("the disk of another one is %q", got)
	}

	r := &report{}
	r.volume(v, "data", "u-web")
	if len(r.WaitsFor) != 1 || r.WaitsFor[0].Condition != storagev1alpha1.ConditionFenceIntegrity {
		t.Errorf("the VM waits for %+v, want only what is wrong with the storage", r.WaitsFor)
	}
	if len(r.Notes) != 1 || r.Notes[0].Object != "volume web-data" || !strings.Contains(r.Notes[0].Means, "its data goes with the VM") {
		t.Errorf("the notes are %+v", r.Notes)
	}

	r = &report{}
	r.volume(v, "data", "u-other")
	if len(r.WaitsFor) != 2 || len(r.Notes) != 0 {
		t.Errorf("another VM waits for %+v, with the notes %+v", r.WaitsFor, r.Notes)
	}
}
