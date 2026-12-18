// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package computelet

import (
	"testing"

	"github.com/ectobase/ectobase/eri/fake"
	identityv1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/identity/v1alpha1"
	machinev1alpha1 "github.com/ectobase/ectobase/eri/gen/ectobase/eri/machine/v1alpha1"
)

var machineService = machinev1alpha1.MachineRuntime_ServiceDesc.ServiceName

func TestCheckInfo(t *testing.T) {
	tests := []struct {
		name string
		info *identityv1alpha1.GetInfoResponse
		ok   bool
	}{
		{"serves the service at the contract version", &identityv1alpha1.GetInfoResponse{ContractVersion: "v1alpha1", Services: []string{"x.Y", machineService}}, true},
		{"another contract version", &identityv1alpha1.GetInfoResponse{ContractVersion: "v1beta1", Services: []string{machineService}}, false},
		{"no contract version", &identityv1alpha1.GetInfoResponse{Services: []string{machineService}}, false},
		{"service missing", &identityv1alpha1.GetInfoResponse{ContractVersion: "v1alpha1", Services: []string{"x.Y"}}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := CheckInfo(tt.info, machineService); (err == nil) != tt.ok {
				t.Fatalf("CheckInfo = %v, want ok=%v", err, tt.ok)
			}
		})
	}
}

func TestCheckEndpoint(t *testing.T) {
	caps, err := CheckEndpoint(t.Context(), fake.Serve(t, fake.NewMachineRuntime().Register), machineService)
	if err != nil {
		t.Fatalf("CheckEndpoint against the fake MachineRuntime: %v", err)
	}
	if caps[CapabilityDeviceKinds] == "" {
		t.Fatalf("capabilities %v lack %s", caps, CapabilityDeviceKinds)
	}

	broken := fake.NewMachineRuntime()
	broken.Services = nil
	if _, err := CheckEndpoint(t.Context(), fake.Serve(t, broken.Register), machineService); err == nil {
		t.Fatal("CheckEndpoint passed an endpoint that does not list MachineRuntime")
	}
}
