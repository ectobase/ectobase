// Copyright ectobase contributors
// SPDX-License-Identifier: Apache-2.0

package hvadmission

import (
	"context"
	"errors"

	"k8s.io/apiserver/pkg/admission"

	runtimeapi "github.com/ectobase/ectobase/api/runtime"
)

// The instance and grant rules follow (S7); until then a host writes none.

func (p *Plugin) instance(string, admission.Attributes, *runtimeapi.MachineInstance) error {
	return errors.New("not yet")
}

func (p *Plugin) networkAttachment(context.Context, string, admission.Attributes, *runtimeapi.NetworkAttachment) error {
	return errors.New("not yet")
}

func (p *Plugin) volumeAttachment(context.Context, string, admission.Attributes, *runtimeapi.VolumeAttachment) error {
	return errors.New("not yet")
}
