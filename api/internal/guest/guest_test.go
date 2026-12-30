// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package guest

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

func TestGuestActivation(t *testing.T) {
	e := Execution{Generation: 3, Epoch: 7, Volumes: sets.New("root", "data"), Interfaces: sets.New("eth0", "eth1")}
	for why, change := range map[string]func(*Report[string]){
		"stale spec":                 func(r *Report[string]) { r.ObservedGeneration-- },
		"old execution":              func(r *Report[string]) { r.ExecutionEpoch-- },
		"zero time":                  func(r *Report[string]) { r.ObservedAt = metav1.Time{} },
		"unlisted disk":              func(r *Report[string]) { r.Volumes[0] = "eth0" },
		"unlisted card":              func(r *Report[string]) { r.Interfaces[0] = "root" },
		"duplicate disk":             func(r *Report[string]) { r.Volumes = append(r.Volumes, "data") },
		"duplicate card":             func(r *Report[string]) { r.Interfaces = append(r.Interfaces, "eth0") },
		"no devices":                 func(r *Report[string]) { r.Volumes = nil; r.Interfaces = nil },
		"oversized disk report":      func(r *Report[string]) { r.Volumes = make([]string, 1000) },
		"oversized interface report": func(r *Report[string]) { r.Interfaces = make([]string, 1000) },
	} {
		t.Run(why, func(t *testing.T) {
			report := Report[string]{ObservedGeneration: 3, ExecutionEpoch: 7, ObservedAt: metav1.Now(), Volumes: []string{"data"}, Interfaces: []string{"eth0"}}
			change(&report)
			if errs := report.Validate(e, func(name string) string { return name }); len(errs) != 1 {
				t.Errorf("got %d errors, want one", len(errs))
			}
		})
	}
}
