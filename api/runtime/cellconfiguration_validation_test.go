// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package runtime

import (
	"context"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func validCellConfiguration() *CellConfiguration {
	return &CellConfiguration{ObjectMeta: metav1.ObjectMeta{Name: CellConfigurationName}, Spec: CellConfigurationSpec{
		LostHostQuarantine: metav1.Duration{Duration: 3 * time.Hour}, HostGracePeriod: metav1.Duration{Duration: 2 * time.Minute},
		MaxClockSkew: metav1.Duration{Duration: 2 * time.Second}, ActivationMargin: metav1.Duration{Duration: 10 * time.Second},
	}}
}

func TestCellConfigurationValidation(t *testing.T) {
	ctx := context.Background()
	if errs := validCellConfiguration().Validate(ctx); len(errs) > 0 {
		t.Fatal(errs)
	}
	edge := validCellConfiguration()
	edge.Spec.MaxClockSkew.Duration, edge.Spec.ActivationMargin.Duration = time.Minute, 0
	if errs := edge.Validate(ctx); len(errs) > 0 {
		t.Fatalf("a skew of exactly 1m and no margin: %v", errs)
	}
	for name, spoil := range map[string]func(*CellConfiguration){
		"not local":           func(c *CellConfiguration) { c.Name = "other" },
		"no quarantine":       func(c *CellConfiguration) { c.Spec.LostHostQuarantine.Duration = 0 },
		"negative quarantine": func(c *CellConfiguration) { c.Spec.LostHostQuarantine.Duration = -time.Hour },
		"no grace":            func(c *CellConfiguration) { c.Spec.HostGracePeriod.Duration = 0 },
		"no skew":             func(c *CellConfiguration) { c.Spec.MaxClockSkew.Duration = 0 },
		"skew over 1m":        func(c *CellConfiguration) { c.Spec.MaxClockSkew.Duration = 61 * time.Second },
		"negative margin":     func(c *CellConfiguration) { c.Spec.ActivationMargin.Duration = -time.Second },
		// A loss or quarantine decision compares times of two processes'
		// clocks (lostAt, quarantineUntil): each must outlast their skew.
		"quarantine at the skew":     func(c *CellConfiguration) { c.Spec.LostHostQuarantine.Duration = c.Spec.MaxClockSkew.Duration },
		"quarantine below the skew":  func(c *CellConfiguration) { c.Spec.LostHostQuarantine.Duration = time.Second },
		"grace at the skew":          func(c *CellConfiguration) { c.Spec.HostGracePeriod.Duration = c.Spec.MaxClockSkew.Duration },
		"grace below the skew":       func(c *CellConfiguration) { c.Spec.HostGracePeriod.Duration = time.Second },
		"a restore of no phase":      func(c *CellConfiguration) { c.Spec.Restore = &CellRestore{StartedAt: metav1.Now()} },
		"a restore of another phase": func(c *CellConfiguration) { c.Spec.Restore = &CellRestore{Phase: "Done", StartedAt: metav1.Now()} },
	} {
		c := validCellConfiguration()
		spoil(c)
		if errs := c.Validate(ctx); len(errs) == 0 {
			t.Errorf("%s: accepted", name)
		}
		if errs := c.ValidateUpdate(ctx, validCellConfiguration()); len(errs) == 0 {
			t.Errorf("%s: accepted as an update", name)
		}
	}
	// A cell admin tunes the configuration: every field may change.
	changed := validCellConfiguration()
	changed.Spec.HostGracePeriod.Duration = 30 * time.Second
	if errs := changed.ValidateUpdate(ctx, validCellConfiguration()); len(errs) > 0 {
		t.Fatalf("tuning the grace period: %v", errs)
	}
	// The restore marker (cell allocation and fencing design §4.17).
	for _, phase := range []CellRestorePhase{CellRestoreEstablishing, CellRestoreEstablished} {
		c := validCellConfiguration()
		c.Spec.Restore = &CellRestore{Phase: phase, StartedAt: metav1.Now(), Reason: "etcd restored from the 02:00 snapshot"}
		if errs := c.Validate(ctx); len(errs) > 0 {
			t.Errorf("a restore %s: %v", phase, errs)
		}
	}
}
